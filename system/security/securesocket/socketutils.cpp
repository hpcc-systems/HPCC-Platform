/*##############################################################################

    HPCC SYSTEMS software Copyright (C) 2025 HPCC Systems®.

    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
############################################################################## */

#include <string>
#include <unordered_set>
#include <functional>
#include <algorithm>
#include <thread>
#include <system_error>
#include <limits.h>

#include "platform.h"
#include "socketutils.hpp"

#include "jmutex.hpp"
#include "jsocket.hpp"
#include "jexcept.hpp"
#include "jio.hpp"
#include "jmisc.hpp"
#include "jthread.hpp"
#include "jqueue.tpp"
#include "jtime.hpp"
#include "jprop.hpp"
#include "jregexp.hpp"
#include "jdebug.hpp"
#include "jiouring.hpp"
#include "jerror.hpp"
#include "jptree.hpp"

//#define TRACE_MAX_MESSAGES

// Enable multishot accept support (disable for testing single-shot fallback)
#ifndef USE_MULTISHOT_ACCEPT
#define USE_MULTISHOT_ACCEPT 1
#endif

//---------------------------------------------------------------------------------------------------------------------

CReadSocketHandler::CReadSocketHandler(ISocketMessageProcessor & _processor, IAsyncProcessor * _asyncReader, ISocket *_socket, size32_t _minSize, size32_t _maxSize)
 :  onlyProcessFirstRead(_processor.onlyProcessFirstRead()), processMultipleMessages(!_processor.onlyProcessFirstRead()),
    processor(_processor), asyncReader(_asyncReader), socket(_socket), minSize(_minSize), maxReadSize(_maxSize)
{
    assertex(!(onlyProcessFirstRead && processMultipleMessages)); // If only processing the first read then we can't process multiple messages
    assertex(!(asyncReader && !processMultipleMessages));           // Async code must process multiple messages - because reading size is not limited
    lastActivityCycles = get_cycles_now();
    SocketEndpoint peerEP;
    socket->getPeerEndpoint(peerEP);
    peerEP.getHostText(peerHostText); // always used by handleAcceptedSocket
    peerEndpointText.append(peerHostText); // only used if tracing an error
    if (peerEP.port)
        peerEndpointText.append(':').append(peerEP.port);
    buffer.ensure(maxReadSize);
}


bool CReadSocketHandler::close()
{
    // will block any pending notifySelected on this socket
    CriticalBlock b(crit);
    if (!closedOrHandled)
    {
        closedOrHandled = true;
        return true;
    }
    return false;
}

bool CReadSocketHandler::closeIfTimedout(cycle_t now, cycle_t timeoutCycles)
{
    if ((now - lastActivityCycles) >= timeoutCycles)
        return close();

    return false;
}

#ifdef TRACE_MAX_MESSAGES
static unsigned maxMessages{1};
#endif

// ISocketSelectNotify impl.
bool CReadSocketHandler::notifySelected(ISocket *sock, unsigned selected)
{
    Owned<IJSOCK_Exception> exception;
    {
        CLeavableCriticalBlock b(crit);
        if (closedOrHandled)
            return false;

        lastActivityCycles = get_cycles_now();
        try
        {
            // Only read as much data as we know we need - because sends may have been combined into a single packet.
            // If the handler is not one-shot, and it can support multiple messages, then it should be possible
            // to read maxSize, and then process a sequence of messages instead.  That would be more efficient.
            size32_t toRead = requiredSize ? requiredSize : minSize;

            // If we can process multiple messages, then read as much as we can, up to maxReadSize
            if (processMultipleMessages && (toRead < maxReadSize))
                toRead = maxReadSize;

            // Buffer is only used as a block of memory - could switch to a MemoryAttr and use ensure
            byte * target = (byte *)buffer.ensure(toRead);
            size32_t maxToRead = toRead-readSoFar;
            size32_t rd = 0;
            sock->readtms(target+readSoFar, 0, maxToRead, rd, 60000); // long enough!
            readSoFar += rd;

            if (!requiredSize && (readSoFar >= minSize))
                requiredSize = processor.getMessageSize(target);

            if (requiredSize && (readSoFar >= requiredSize))
            {
                // Ensure that this socket handler does not get destroyed when processing the message as a
                // side-effect of removing it from the processor
                Linked<CReadSocketHandler> savedHandler = this;

                assertex(processMultipleMessages || readSoFar == requiredSize);
                if (onlyProcessFirstRead)
                {

                    // process() will remove itself from handler, and need to avoid it doing so while in 'crit'
                    // since the maintenance thread could also be trying to manipulate handlers and calling closeIfTimedout()
                    closedOrHandled = true;
                    b.ensureLeave();

                    processor.stopProcessing(*this);
                    processor.processMessage(target, readSoFar);
                }
                else
                {
                    processPendingMessages();
                }
            }
        }
        catch (IJSOCK_Exception *e)
        {
            exception.setown(e);
        }
    }

    //Change from mpcomm - must be outside the critical block, otherwise, crit could be freed while still in use
    if (exception)
        processor.closeConnection(*this, exception);

    return false;
}

void CReadSocketHandler::processPendingMessages()
{
    byte * target = buffer.bytes();
    //Walk the data that has been received, processing all the complete messages
    size32_t offset = 0;
    [[maybe_unused]] unsigned numMessages = 0;
    while (offset <= readSoFar - minSize)
    {
        size32_t msgSize = processor.getMessageSize(target + offset);
        if (msgSize > readSoFar - offset)
            break;
        try
        {
           processor.processMessage(target + offset, msgSize);
        }
        catch (IException * e)
        {
            // Log the exception, but keep processing any remaining messages
            VStringBuffer msg("Exception caught processing message from %s", peerEndpointText.str());
            EXCLOG(e, msg.str());
            e->Release();
        }
        catch (...)
        {
            ERRLOG("Unknown exception caught processing message from %s", peerEndpointText.str());
        }

        offset += msgSize;
        numMessages++;
    }

#ifdef TRACE_MAX_MESSAGES
    if (numMessages > maxMessages)
    {
        maxMessages = numMessages;
        DBGLOG("Max messages in one read: %u", maxMessages);
    }
#endif

    //Now prepare for the next request - copy any remaining data to the start of the buffer
    size32_t remaining = readSoFar - offset;
    if (remaining)
        memmove(target, target + offset, remaining);

    // And reset the state about the number of bytes read so far
    readSoFar = remaining;
    requiredSize = (minSize == maxReadSize) ? minSize : 0;
    if (readSoFar >= minSize)
        requiredSize = processor.getMessageSize(target);
}

void CReadSocketHandler::startAsyncRead()
{
    // Only read as much data as we know we need - because sends may have been combined into a single packet.
    // If the handler is not one-shot, and it can support multiple messages, then it should be possible
    // to read maxSize, and then process a sequence of messages instead.  That would be more efficient.
    size32_t toRead = requiredSize ? requiredSize : minSize;

    // If we can process multiple messages, then read as much as we can, up to maxReadSize
    if (toRead < maxReadSize)
        toRead = maxReadSize;

    buffer.ensure(toRead);
    byte * target = buffer.bytes();
    size32_t maxToRead = toRead-readSoFar;
    try
    {
        asyncReader->enqueueSocketRead(socket, target+readSoFar, maxToRead, *this);
    }
    catch (IException * _e)
    {
        Owned<IException> e = _e;
        if (e->errorCode() != JLIBERR_SystemIOUringQueueExhausted)
            throw e.getClear();

        StringBuffer msg;
        e->errorMessage(msg);
        OERRLOG("Unable to rearm async socket read: %s", msg.str());
        Owned<IJSOCK_Exception> exception = createJSocketException(JSOCKERR_connection_failed,
            "Unable to rearm async socket read because the io_uring submission queue is exhausted", __FILE__, __LINE__);
        processor.closeConnection(*this, exception);
    }
}

bool CReadSocketHandler::onAsyncComplete(int result)
{
    //This is called on the completion of an async read
    if (result < 0)
    {
        Owned<IJSOCK_Exception> exception = createJSocketException(result, "Read error", __FILE__, __LINE__);
        processor.closeConnection(*this, exception);
        return false; // Handler is persistent, processor manages its lifecycle
    }

    if (result == 0)
    {
        Owned<IJSOCK_Exception> exception = createJSocketException(JSOCKERR_graceful_close, "Connection closed", __FILE__, __LINE__);
        processor.closeConnection(*this, exception);
        return false; // Handler is persistent, processor manages its lifecycle
    }

    readSoFar += result;

    if (!requiredSize && (readSoFar >= minSize))
        requiredSize = processor.getMessageSize(buffer.bytes());

    if (requiredSize && (readSoFar >= requiredSize))
    {
        processPendingMessages();
    }

    startAsyncRead();
    return false; // Handler is persistent, continues reading
}

//---------------------------------------------------------------------------------------------------------------------

//This class uses a select handler to maintain a list of sockets that are being listened to
//It has the option for closing sockets that have been idle for too long
CReadSelectHandler::CReadSelectHandler(unsigned inactiveCloseTimeoutMs, unsigned _maxListenHandlerSockets, bool useIOUring)
: maxListenHandlerSockets(_maxListenHandlerSockets ? _maxListenHandlerSockets : ~0U)
{
    if (useIOUring)
    {
        Owned<IPropertyTree> config = getComponentConfigSP();
        // MORE: Update queue depth to allow the max number of connections
        constexpr bool useThreadForCompletion = true;
        asyncReader.setown(createURingProcessorIfEnabled(config->queryPropTree("iouring"), useThreadForCompletion));
    }

    if (!asyncReader)
    {
        constexpr unsigned socketsPerThread = 50;
        selectHandler.setown(createSocketEpollHandler("CSocketConnectionListener", socketsPerThread));
        //selectHandler.setown(createSocketSelectHandler());
        selectHandler->start();
    }

    timeoutCycles = millisec_to_cycle(inactiveCloseTimeoutMs);
    if (timeoutCycles)
    {
        auto maintenanceFunc = [&]
        {
            while (!aborting)
            {
                if (maintenanceSem.wait(10000)) // check every 10s
                    break;
                clearupSocketHandlers();
            }
        };
        maintenanceThread = std::thread(maintenanceFunc);
    }
}

CReadSelectHandler::~CReadSelectHandler()
{
    // Ensure aborting is set to stop any new operations
    aborting = true;
    
    if (timeoutCycles)
    {
        maintenanceSem.signal();
        maintenanceThread.join();
    }
    
    // Close all remaining handlers before destruction
    // This prevents handlers from calling virtual methods on a partially-destroyed object
    std::vector<Owned<CReadSocketHandler>> toClose;
    {
        CriticalBlock b(handlersCS);
        for (auto it = handlers.begin(); it != handlers.end(); )
        {
            CReadSocketHandler *handler = *it;
            if (handler->close())
            {
                toClose.push_back(LINK(handler));
                if (selectHandler)
                    selectHandler->remove(handler->querySocket());
            }
            it = handlers.erase(it);
        }
    }
    
    // Close all sockets outside the critical section
    for (auto &handler : toClose)
    {
        try
        {
            handler->querySocket()->close();
        }
        catch (...)
        {
            // Ignore exceptions during cleanup
        }
    }
}

void CReadSelectHandler::add(ISocket *sock)
{
    while (true)
    {
        unsigned numHandlers;
        {
            CriticalBlock b(handlersCS);
            numHandlers = handlers.size();
        }
        if (numHandlers < maxListenHandlerSockets)
            break;
        DBGLOG("Too many handlers (%u), waiting for some to be processed (max limit: %u)", numHandlers, maxListenHandlerSockets);
        MilliSleep(1000);
    }

    Owned<CReadSocketHandler> socketHandler = createSocketHandler(sock);

    size_t numHandlers;
    {
        CriticalBlock b(handlersCS);
        constexpr unsigned mode = SELECTMODE_READ;
        if (selectHandler)
            selectHandler->add(sock, mode, socketHandler); // NB: sock and handler linked by select handler
        handlers.emplace_back(socketHandler);
        numHandlers = handlers.size();
    }
    if (asyncReader)
        socketHandler->startAsyncRead();

    if (0 == (numHandlers % 100)) // for info. log at each 100 boundary
        DBGLOG("handlers = %u", (unsigned)numHandlers);
}

void CReadSelectHandler::closeConnection(CReadSocketHandler &socketHandler, IJSOCK_Exception *exception)
{
    unsigned sofar = socketHandler.queryReadSoFar();
    if (sofar) // read something
    {
        VStringBuffer errMsg("Invalid number of connection bytes (%u) serialized from: %s", sofar, socketHandler.queryPeerEndpointText());
        FLLOG(MCoperatorWarning, "%s", errMsg.str());
    }

    Linked<CReadSocketHandler> handler = &socketHandler;
    {
        CriticalBlock b(handlersCS);
        if (selectHandler)
            selectHandler->remove(socketHandler.querySocket());
        handlers.remove(&socketHandler);
    }
    handler->querySocket()->close();
}

void CReadSelectHandler::stopProcessing(CReadSocketHandler & socket)
{
    CriticalBlock b(handlersCS);
    if (selectHandler)
        selectHandler->remove(socket.querySocket());
    handlers.remove(&socket);
}

void CReadSelectHandler::clearupSocketHandlers()
{
    assertex(timeoutCycles);

    std::vector<Owned<CReadSocketHandler>> toClose;
    {
        cycle_t nowCycles = get_cycles_now();
        CriticalBlock b(handlersCS);
        auto it = handlers.begin();
        while (true)
        {
            if (it == handlers.end())
                break;
            CReadSocketHandler *socketHandler = *it;
            if (socketHandler->closeIfTimedout(nowCycles, timeoutCycles))
            {
                toClose.push_back(LINK(socketHandler));
                it = handlers.erase(it);
            }
            else
                ++it;
        }
    }
    for (auto &socketHandler: toClose)
    {
        try
        {
            Owned<IJSOCK_Exception> e = createJSocketException(JSOCKERR_timeout_expired, "Connect timeout expired", __FILE__, __LINE__);
            closeConnection(*socketHandler, e);
        }
        catch (IException *e)
        {
            EXCLOG(e, "CReadSelectHandler::maintenanceFunc");
            e->Release();
        }
    }
}

// This class starts a thread that listens on a socket.  When a connection is made it adds the socket to a select handler.
// When data is written to the socket it will call the notify handler.

//---------------------------------------------------------------------------------------------------------------------

CSocketConnectionListener::CSocketConnectionListener(unsigned port, bool _useTLS, unsigned _inactiveCloseTimeoutMs, unsigned _maxListenHandlerSockets, bool _useIOUring)
    : CReadSelectHandler(_inactiveCloseTimeoutMs, _maxListenHandlerSockets, _useIOUring), Thread("CSocketConnectionListener"), useTLS(_useTLS)
{
    // Prefer multishot when io_uring is available. The listener falls back to
    // single-shot on the same ring if the kernel reports multishot unsupported.
    if (asyncReader)
    {
        acceptMethod.store(AcceptMethod::MultishotAccept);
        try
        {
            acceptRetryThread = std::thread([this]
            {
                while (!aborting)
                {
                    acceptRetrySem.wait();
                    if (aborting)
                        break;

                    unsigned delayMs = acceptRetryDelayMs.load();
                    acceptRetryDelayMs.store(std::min(delayMs * 2, 1000U));
                    if (!acceptRetrySem.wait(delayMs) && !aborting)
                        startAccept();
                }
            });
        }
        catch (const std::system_error &e)
        {
            OERRLOG("Failed to start accept retry worker; falling back to select-thread accept: %s", e.what());
            acceptMethod.store(AcceptMethod::SelectThread);
        }
    }
    else
        acceptMethod.store(AcceptMethod::SelectThread);

    try
    {
        if (port)
            startPort(port);

        if (useTLS)
            secureContextServer.setown(createSecureSocketContextSecretSrv("local", nullptr, true));

        const char *acceptMethodStr = "unknown";
        switch (acceptMethod.load())
        {
        case AcceptMethod::MultishotAccept: acceptMethodStr = "io_uring multishot"; break;
        case AcceptMethod::SingleshotAccept: acceptMethodStr = "io_uring singleshot"; break;
        case AcceptMethod::SelectThread: acceptMethodStr = "select()"; break;
        }
        PROGLOG("CSocketConnectionListener TLS: %s, accept method: %s", useTLS ? "on" : "off", acceptMethodStr);
    }
    catch (...)
    {
        // The destructor will not run if construction fails. Drain callbacks
        // while the listener's members are still alive, then propagate the error.
        stop();
        if (asyncReader)
            asyncReader->terminate();
        throw;
    }
}

CSocketConnectionListener::~CSocketConnectionListener()
{
    // Ensure stop() has been called
    stop();
    
    // Terminate the async reader before base class destructors run
    // This ensures URingCompletionThread stops before we destroy handlers/selectHandler
    if (asyncReader)
        asyncReader->terminate();
}

bool CSocketConnectionListener::checkSelfDestruct(const void *p,size32_t sz)
{
    const byte *b = (const byte *)p;
    while (sz--)
        if (*(b++)!=0xff)
            return false;

    try {
        if (listenSocket) {
            shutdownAndCloseNoThrow(listenSocket);
            listenSocket.clear();
        }
    }
    catch (...)
    {
        PROGLOG("CSocketConnectionListener::selfDestruct socket close failure");
    }
    return true;
}

void CSocketConnectionListener::startPort(unsigned short port)
{
    if (!listenSocket)
    {
        unsigned listenQueueSize = 600; // default
        listenSocket.setown(ISocket::create(port, listenQueueSize));
    }

    AcceptMethod method = acceptMethod.load();
    if (method == AcceptMethod::SelectThread)
    {
        // Fall back to the traditional accept thread
        Thread::start(false);
    }
    else
        startAccept();
}

int CSocketConnectionListener::run()
{
#ifdef _TRACE
    LOG(MCdebugInfo, "MP: Connect Thread Starting - accept loop");
#endif
    Owned<IException> exception;

    while (!aborting)
    {
        Owned<ISocket> sock;
        try
        {
            sock.setown(listenSocket->accept(true));
        }
        catch (IException *e)
        {
            exception.setown(e);
        }
        if (sock)
        {
#if defined(_USE_OPENSSL)
            if (useTLS)
            {
                Owned<ISecureSocket> ssock = secureContextServer->createSecureSocket(sock.getClear());
                int tlsTraceLevel = SSLogMin;
//                if (parent->mpTraceLevel >= MPVerboseMsgThreshold)
//                    tlsTraceLevel = SSLogMax;
                int status = ssock->secure_accept(tlsTraceLevel);
                if (status < 0)
                {
                    ssock->close();
                    PROGLOG("MP Connect Thread: failed to accept secure connection");
                    continue;
                }
                sock.setown(ssock.getClear());
            }
#endif // OPENSSL

#ifdef _FULLTRACE
            StringBuffer s;
            SocketEndpoint ep1;
            sock->getPeerEndpoint(ep1);
            PROGLOG("MP: Connect Thread: socket accepted from %s",ep1.getEndpointHostText(s).str());
#endif
            sock->set_keep_alive(true);

            // NB: creates a CSocketHandler that is added to the select handler.
            // it will manage the handling of the incoming ConnectHdr header only.
            // After that, the socket will be removed from the connectSelectHandler,
            // a CMPChannel will be estalbished, and the socket will be added to the MP CMPPacketReader select handler.
            // See handleAcceptedSocket.
            CReadSelectHandler::add(sock);
        }
        else
        {
            if (!aborting)
            {
                if (exception)
                {
                    constexpr unsigned sleepSecs = 5;
                    // Log and pause for a few seconds, because accept loop may have failed due to handle exhaustion.
                    VStringBuffer msg("MP accept failed. Accept loop will be paused for %u seconds", sleepSecs);
                    EXCLOG(exception, msg.str());
                    exception.clear();
                    MilliSleep(sleepSecs * 1000);
                }
                else // not sure this can ever happen (no exception, still running, and sock==nullptr)
                    LOG(MCdebugInfo, "MP Connect Thread accept returned NULL");
            }
        }
    }
    return 0;
}


void CSocketConnectionListener::stop()
{
    CriticalBlock stopBlock(stopCS);
    bool wasAborting = aborting.exchange(true);
    if (!wasAborting)
    {
        AcceptMethod method = acceptMethod.load();
        if (method != AcceptMethod::SelectThread)
        {
            // Cancel io_uring accept operations (both multishot and single-shot)
            bool cancelQueued = false;
            {
                CriticalBlock b(acceptCS);
                if (asyncReader && listenSocket && pendingAcceptCallbacks.load())
                {
                    try
                    {
                        asyncReader->cancelAccept(listenSocket);
                        cancelQueued = true;
                    }
                    catch (IException * _e)
                    {
                        Owned<IException> e = _e;
                        StringBuffer msg;
                        e->errorMessage(msg);
                        OERRLOG("Unable to queue async socket accept cancellation during shutdown; continuing teardown: %s", msg.str());
                    }
                    catch (...)
                    {
                        OERRLOG("Unexpected failure queueing async socket accept cancellation during shutdown; continuing teardown");
                    }
                }
            }
            
            // Wait for the cancellation only if it was queued. If allocation failed,
            // keep this callback alive until the async reader is terminated.
            constexpr unsigned timeoutMs = 5000; // 5 seconds should be plenty
            if (cancelQueued && pendingAcceptCallbacks.load() && !shutdownSem.wait(timeoutMs))
            {
                // The completion may have raced with the timeout.
                if (pendingAcceptCallbacks.load() > 0)
                    OERRLOG("Timeout waiting for accept cancellation to complete");
            }
        }
        else
        {
            // Cancel the blocking accept call for the thread
            if (listenSocket)
                listenSocket->cancel_accept();

            // ensure CSocketConnectionListener::run() has exited, and is not accepting more sockets
            if (listenSocket && !join(1000*60*5))   // should be pretty instant
                printf("CSocketConnectionListener::stop timed out\n");
        }
    }

    std::thread retryThread;
    {
        CriticalBlock b(acceptRetryCS);
        if (acceptRetryThread.joinable())
        {
            acceptRetrySem.signal();
            retryThread = std::move(acceptRetryThread);
        }
    }
    if (retryThread.joinable())
        retryThread.join();
        
    // Close the listen socket to prevent any further connections
    if (listenSocket)
    {
        try
        {
            shutdownAndCloseNoThrow(listenSocket);
            listenSocket.clear();
        }
        catch (...)
        {
            OERRLOG("CSocketConnectionListener::stop socket close failure");
        }
    }
}

void CSocketConnectionListener::startAccept()
{
    CriticalBlock b(acceptCS);
    if (aborting || !asyncReader || !listenSocket)
        return;

    // A multishot accept has one persistent callback; single-shot accepts need
    // the same guard to prevent overlapping submissions during rearming.
    unsigned expected = 0;
    if (!pendingAcceptCallbacks.compare_exchange_strong(expected, 1))
        return;

    try
    {
        if (acceptMethod.load() == AcceptMethod::MultishotAccept)
        {
#if USE_MULTISHOT_ACCEPT
            asyncReader->enqueueSocketMultishotAccept(listenSocket, *this);
#else
            acceptMethod.store(AcceptMethod::SingleshotAccept);
            asyncReader->enqueueSocketAccept(listenSocket, *this);
#endif
        }
        else
            asyncReader->enqueueSocketAccept(listenSocket, *this);
    }
    catch (IException * _e)
    {
        Owned<IException> e = _e;
        clearPendingAccept();
        if (e->errorCode() != JLIBERR_SystemIOUringQueueExhausted)
            throw e.getClear();

        StringBuffer msg;
        e->errorMessage(msg);
        OERRLOG("Unable to queue async socket accept; retrying: %s", msg.str());
        scheduleAcceptRetry();
    }
}

void CSocketConnectionListener::clearPendingAccept()
{
    unsigned expected = 1;
    // Signal stop when the final accept callback has drained.
    if (pendingAcceptCallbacks.compare_exchange_strong(expected, 0) && aborting)
        shutdownSem.signal();
}

void CSocketConnectionListener::scheduleAcceptRetry()
{
    if (aborting)
        return;

    // Keep resource-error backoff off the io_uring completion thread.
    acceptRetrySem.signal();
}

class CAsyncTLSAcceptCallback : public CSimpleInterfaceOf<IAsyncCallback>
{
private:
    void closeSecureSocketNoThrow()
    {
        if (!secureSocket)
            return;
        try
        {
            secureSocket->close();
        }
        catch (...)
        {
            OERRLOG("MP Connect Thread: secure socket close failed during async TLS accept cleanup");
        }
    }

    Linked<CSocketConnectionListener> listener;
    Owned<ISecureSocket> secureSocket;
    
public:
    CAsyncTLSAcceptCallback(CSocketConnectionListener * _listener, ISecureSocket * _secureSocket)
        : listener(_listener), secureSocket(_secureSocket)
    {
    }
    
    virtual bool onAsyncComplete(int result) override
    {
        if (result < 0)
        {
            closeSecureSocketNoThrow();
            if (result != PORT_CHECK_SSL_ACCEPT_ERROR)
                PROGLOG("MP Connect Thread: failed to async accept secure connection (result=%d)", result);
            return true; // Callback complete, processor will Release()
        }
        
        // Success - add the socket to the handler
        try
        {
#ifdef _FULLTRACE
            StringBuffer s;
            SocketEndpoint ep1;
            secureSocket->getPeerEndpoint(ep1);
            PROGLOG("MP: Connect Thread: async TLS socket accepted from %s", ep1.getEndpointHostText(s).str());
#endif
            secureSocket->set_keep_alive(true);
            listener->add(secureSocket.get());
        }
        catch (IException *e)
        {
            EXCLOG(e, "Error adding async accepted connection");
            e->Release();
            closeSecureSocketNoThrow();
        }
        return true; // Callback complete, processor will Release()
    }
    
    virtual void afterCompletion() override
    {
        Release();
    }
};

void CSocketConnectionListener::handleAcceptedConnection(int socketfd)
{
    Owned<ISocket> sock;
    try
    {
        sock.setown(ISocket::attach(socketfd));

        if (sock)
        {
#if defined(_USE_OPENSSL)
            if (useTLS)
            {
                Owned<ISecureSocket> ssock = secureContextServer->createSecureSocket(sock.getClear());
                int tlsTraceLevel = SSLogMin;
                
                // Use async TLS accept if io_uring is available
                if (asyncReader)
                {
                    ISecureSocket * secureSocket = ssock;
                    Owned<CAsyncTLSAcceptCallback> callback = new CAsyncTLSAcceptCallback(this, ssock.getClear());
                    // Transfer ownership to async operation; callback releases itself via afterCompletion()
                    secureSocket->startAsyncAccept(asyncReader, *callback.getClear(), tlsTraceLevel);
                    // The callback will handle completion - don't add socket here
                    return;
                }
                else
                {
                    // Fallback to synchronous TLS accept
                    int status = ssock->secure_accept(tlsTraceLevel);
                    if (status < 0)
                    {
                        ssock->close();
                        PROGLOG("MP Connect Thread: failed to accept secure connection");
                        return;
                    }
                    sock.setown(ssock.getClear());
                }
            }
#endif // OPENSSL

#ifdef _FULLTRACE
            StringBuffer s;
            SocketEndpoint ep1;
            sock->getPeerEndpoint(ep1);
            PROGLOG("MP: Connect Thread: socket accepted from %s",ep1.getEndpointHostText(s).str());
#endif
            sock->set_keep_alive(true);
            CReadSelectHandler::add(sock);
        }
        else
        {
            // ISocket::attach() returned null - close the FD manually
            ::close(socketfd);
        }
    }
    catch (IException *e)
    {
        EXCLOG(e, "Error handling accepted connection");
        e->Release();
        // Ensure the socket is closed if attach succeeded but later operations failed
        if (sock)
            sock->close();
        else
            ::close(socketfd);  // If attach failed, close the raw FD
    }
    catch (...)
    {
        OERRLOG("Unexpected exception handling accepted connection");
        if (sock)
            sock->close();
        else
            ::close(socketfd);
    }
}

bool CSocketConnectionListener::onAsyncComplete(int result)
{
    return onAsyncComplete(result, 0);
}

bool CSocketConnectionListener::onAsyncComplete(int result, unsigned flags)
{
    // F_MORE means the multishot accept remains active; only a terminal CQE
    // permits fallback or submission of a replacement accept.
    const bool operationContinues = (flags & asyncCompletionMore) != 0;

    if (aborting.load())
    {
        // A successful CQE owns a new descriptor even when teardown prevents
        // handing it to the normal connection path.
        if (result >= 0)
            ::close(result);
        if (!operationContinues)
            clearPendingAccept();
        return false;
    }

    if (result < 0)
    {
        int err = -result;
        if (err == ECANCELED)
        {
            // An unexpected terminal cancellation leaves no accept active.
            WARNLOG("Accept operation was cancelled unexpectedly");
            if (!operationContinues)
            {
                clearPendingAccept();
                startAccept();
            }
            return false;
        }

        if (err == EINVAL && acceptMethod.load() == AcceptMethod::MultishotAccept && !operationContinues)
        {
            // EINVAL terminates the multishot request; retry in single-shot
            // mode rather than abandoning the listener.
            acceptMethod.store(AcceptMethod::SingleshotAccept);
            FLLOG(MCoperatorWarning, "Multishot accept is unsupported; falling back to single-shot io_uring accept");
            clearPendingAccept();
            startAccept();
            return false;
        }

        // The multishot request is still active; do not submit a duplicate.
        if (operationContinues)
            return false;

        clearPendingAccept();
        if (err == EINVAL)
        {
            OERRLOG("Single-shot io_uring accept failed with EINVAL; listener will not be rearmed");
            return false;
        }

        if (err == EAGAIN || err == EWOULDBLOCK || err == ECONNABORTED)
        {
            // These are transient at the accept boundary; retry immediately.
            startAccept();
        }
        else
        {
            if (err == EMFILE || err == ENFILE || err == ENOBUFS || err == ENOMEM)
                OERRLOG("Accept resource exhaustion (error: %d); retrying with backoff", result);
            else
                WARNLOG("Accept operation failed (error: %d); retrying with backoff", result);

            // Resource and unexpected errors may persist, so defer rearming.
            scheduleAcceptRetry();
        }
        return false;
    }

    if (aborting.load())
    {
        ::close(result);
        if (!operationContinues)
            clearPendingAccept();
        return false;
    }

    acceptRetryDelayMs.store(25);
    // Successful single-shot accepts are rearmed below; multishot accepts
    // continue automatically when F_MORE is set.
    handleAcceptedConnection(result);
    if (!operationContinues)
    {
        clearPendingAccept();
        startAccept();
    }
    return false;
}

//---------------------------------------------------------------------------------------------------------------------

CSocketTarget::CSocketTarget(CTcpSender & _sender, const SocketEndpoint & _ep) : sender(_sender), ep(_ep)
{
}

CSocketTarget::~CSocketTarget()
{
    free(addr);
}

void CSocketTarget::connect()
{
    // Must be called within a critical section....
    try
    {
        socket.setown(ISocket::connect_timeout(ep, 5000));
        if (socket)
        {
            // Keep track of the number of connections - a useful stat, and to distinguish between initial connection and reconnection.
            numConnects++;
            sender.configureConnectedSocket(socket);
            if (sender.lowLatency)
                socket->set_nagle(false);
        }
    }
    catch (IException * e)
    {
        socket.clear();
        e->Release();
    }
}

unsigned CSocketTarget::dropPendingRequests()
{
    for (unsigned i = 0; i < numRequests; i++)
    {
        unsigned index = wrapIndex(headRequestIndex + i);
        void * buffer = buffers[index];
        sender.releaseBuffer(buffer);
    }
    numRequests = 0;
    unsigned numToSignal = threadsWaiting;
    threadsWaiting = 0;
    return numToSignal;
}

ISocket * CSocketTarget::getSocket()
{
    CriticalBlock b(crit);
    return LINK(querySocket());
}

ISocket * CSocketTarget::querySocket()
{
    if (!socket)
        connect();
    return socket;
}

size32_t CSocketTarget::writeSync(const void * data, size32_t len)
{
    // Only one thread can write to the socket at a time - otherwise data can be interleaved (and other problems!)
    CriticalBlock b(crit);
    ISocket * target = querySocket();
    if (!target)
        return 0;

    try
    {
        return target->write(data, len);
    }
    catch (IException * e)
    {
        //Force a reconnect next time - could add retry loop and logic...
        socket.clear();
        throw;
    }
}

void CSocketTarget::waitForRequestSpace(CLeavableCriticalBlock & block)
{
    threadsWaiting++;
    block.ensureLeave();
    waitSem.wait();
    block.ensureEnter();
}

void CSocketTarget::writeAsync(const void * data, size32_t len, void * ownedBuffer)
{
    if (!sender.asyncSender)
    {
        writeSync(data, len);
        sender.releaseBuffer(ownedBuffer);
        return;
    }

    CLeavableCriticalBlock block(crit);
    for(;;)
    {
        //If reconnecting, drop the packets until the connection has succeeded.
        if (unlikely((state == State::Aborting) || (state == State::Reconnecting)))
        {
            sender.releaseBuffer(ownedBuffer);
            return;
        }

        //Ensure there is space to record the next item to send..
        //Maybe this should always expand rather than block???
        if (likely(numRequests != maxQueueDepth))
            break;

        waitForRequestSpace(block);
    }

    //First of all, record the new request in the list of pending items
    unsigned nextRequestIndex = wrapIndex(headRequestIndex + numRequests);

    requests[nextRequestIndex].len = len;
    requests[nextRequestIndex].data = data;
    buffers[nextRequestIndex] = ownedBuffer;
    numRequests++;

    //Check for completions - because it may mean this request can be processed immediately
    sender.asyncSender->checkForCompletions();

    //Depending on the current state, we may need to start a new async operation
    switch (state)
    {
    case State::Unconnected:
        startAsyncConnect();
        break;
    case State::Connected:
        startAsyncWrite();
        break;
    default:
        //Need to wait for the async operation to complete.
        break;
    }
}

void CSocketTarget::startAsyncWrite()
{
    state = State::Writing;
    try
    {
        if (numRequests > 1)
        {
            unsigned numToWrite = std::min(numRequests, maxBufferWrites);
            for (unsigned i = 0; i < numToWrite; i++)
            {
                WriteRequest & request = requests[wrapIndex(headRequestIndex + i)];
                sendInfo[i].iov_base = (void *)request.data;
                sendInfo[i].iov_len = request.len;
            }

            sender.asyncSender->enqueueSocketWriteMany(socket, sendInfo, numToWrite, *this);
        }
        else
        {
            // According to the docs write() is more efficient if there is only a single request
            WriteRequest & request = requests[headRequestIndex];
            sender.asyncSender->enqueueSocketWrite(socket, request.data, request.len, *this);
        }
    }
    catch (IException * _e)
    {
        Owned<IException> e = _e;
        if (e->errorCode() != JLIBERR_SystemIOUringQueueExhausted)
        {
            state = State::Connected;
            throw e.getClear();
        }

        StringBuffer msg;
        e->errorMessage(msg);
        OERRLOG("Unable to queue async socket write; dropping pending writes: %s", msg.str());
        // A failed requeue may follow a partial write, so discard this stream before
        // dropping the remainder to prevent corrupting the next frame.
        state = State::Unconnected;
        socket.clear();
        unsigned waitersToSignal = dropPendingRequests();
        if (waitersToSignal)
            waitSem.signal(waitersToSignal);
    }
}

void CSocketTarget::startAsyncConnect()
{
    state = numConnects ? State::Reconnecting : State::Connecting;

    // Prepare socket for async connection
    try
    {
        bool enableAsyncConnect = true;
        if (enableAsyncConnect && sender.asyncSender)
        {
            size32_t addrlen = 0;
            socket.setown(ISocket::createForAsyncConnect(ep, addr, addrlen));
            if (socket)
            {
                // Queue the async connect operation
                // io_uring copies the addr data during submission, so we must free it after the call
                sender.asyncSender->enqueueSocketConnect(socket, addr, addrlen, *this);
            }
            else
            {
                connect();
                int result = socket ? 0 : -1;
                onAsyncComplete(result);
            }
        }
        else
        {
            // sender is not async - fall back to sync connect
            // addr is guaranteed to be nullptr here (never allocated in this path)
            connect();
            int result = socket ? 0 : -1;
            onAsyncComplete(result);
        }
    }
    catch (IException * e)
    {
        if (e->errorCode() == JLIBERR_SystemIOUringQueueExhausted)
        {
            Owned<IException> owned = e;
            if (addr)
            {
                free(addr);
                addr = nullptr;
            }
            socket.clear();
            state = State::Unconnected;
            StringBuffer msg;
            owned->errorMessage(msg);
            OERRLOG("Unable to queue async socket connect; dropping pending writes: %s", msg.str());
            unsigned waitersToSignal = dropPendingRequests();
            if (waitersToSignal)
                waitSem.signal(waitersToSignal);
            return;
        }

        socket.clear();
        e->Release();
        onAsyncComplete(-1);
    }
    catch (...)
    {
        free(addr);
        addr = nullptr;
        socket.clear();
        onAsyncComplete(-1);
    }
}

bool CSocketTarget::onAsyncComplete(int result)
{
    unsigned newSpaceToSignal = 0;

    {
        CriticalBlock block(crit); // It is possible that a caller has already locked this critical section
        switch (state)
        {
        case State::Connecting:
        case State::Reconnecting:
            if (addr)
            {
                free(addr);
                addr = nullptr;
            }
            if (result < 0)
            {
                StringBuffer epText, cause;
                const char * stateText = (state == State::Connecting) ? "connect" : "reconnect";
                ep.getEndpointHostText(epText);
                getSocketErrorMessage(cause, -result);
                OERRLOG("Failed to %s to %s: %s", stateText, epText.str(), cause.str());

                // Connection failed - clean up socket
                socket.clear();
                
                // If connecting for the first time failed there may be requests queued.  At the moment they are not dropped
                // but uncomment the following line if that is the desired behaviour
                // If reconnecting all items will be dropped already.
                // waitSem.signal(dropPendingRequests());

                // What should this do?  Schedule a delay and then try and reconnect?
                // For the moment set the state so that it will try to connect on the next request
                state = State::Unconnected;
            }
            else
            {
                // Complete the async connection
                try
                {
                    ISocket::completeAsyncConnect(socket, result);
                    numConnects++;
                    sender.configureConnectedSocket(socket);
                    if (sender.lowLatency)
                        socket->set_nagle(false);
                        
                    if (numRequests != 0)
                        startAsyncWrite();
                    else
                        state = State::Connected;
                }
                catch (IException * e)
                {
                    socket.clear();
                    e->Release();
                    state = State::Unconnected;
                }
            }
            break;
        case State::ConnectWaiting:
            startAsyncConnect();
            break;
        case State::Writing:
            if (result >= 0)
            {
                // Iterate until we have marked all the consummed data - this could be from multiple buffers
                while (result)
                {
                    assertex(numRequests);

                    WriteRequest & request = requests[headRequestIndex];
                    if (result >= request.len)
                    {
                        //All of the data is consumed
                        result -= request.len;
                        sender.releaseBuffer(buffers[headRequestIndex]);
                        headRequestIndex = wrapIndex(headRequestIndex + 1);
                        if (threadsWaiting)
                        {
                            newSpaceToSignal++;
                            threadsWaiting--;
                        }
                        numRequests--;
                    }
                    else
                    {
                        //MORE: Add a trace flag to log this
                        //WARNLOG("Short write on socket %u of %zu", result, request.len);

                        //A partial write - need to adjust the size of the request and resubmit
                        request.len -= result;
                        request.data = (const byte *)request.data + result;
                        break;
                    }
                }
                if (numRequests != 0)
                    startAsyncWrite();
                else
                    state = State::Connected;
            }
            else
            {
                int errcode = -result;
                if (errcode == EAGAIN)
                {
                    startAsyncWrite();
                }
                else
                {
                    //connection lost.  Throw away all pending writes and start connecting again
                    newSpaceToSignal = dropPendingRequests();
                    startAsyncConnect();
                }
            }
            break;
        }
    }
    if (newSpaceToSignal)
        waitSem.signal(newSpaceToSignal);
    return false; // Target callback is persistent, managed externally
}


CSocketTarget * CTcpSender::queryWorkerSocket(const SocketEndpoint &ep)
{
    CriticalBlock b(crit);
    auto match = workerSockets.find(ep);
    if (match != workerSockets.end())
        return match->second.get();

    Owned<CSocketTarget> workerSocket = new CSocketTarget(*this, ep);
    workerSockets.emplace(ep, workerSocket);
    return workerSocket;
}

void CTcpSender::configureConnectedSocket(ISocket * socket)
{
}

void CTcpSender::releaseBuffer(void * buffer)
{
    throwUnimplementedX("CTcpSender::releaseBuffer must be implemented by derived class to support async writes");
}
