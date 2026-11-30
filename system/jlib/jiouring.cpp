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

#include "platform.h"

#include "jiouring.ipp"
#include "jiface.hpp"
#include "jptree.hpp"
#include "jmutex.hpp"
#include "jlog.hpp"
#include "jerror.hpp"
#include "jevent.hpp"

#if defined(__linux__) || defined (__FreeBSD__)

#include <liburing.h>
#include <memory>
#include <utility>

// Sentinel value used to identify cancel operation completions that should be discarded
static constexpr uintptr_t CANCEL_SENTINEL = 1;
static constexpr unsigned MAX_SQE_RETRIES = 100;
static constexpr unsigned MAX_SUBMIT_RETRIES = 100;
static constexpr unsigned IOURING_RETRY_DELAY_MS = 1;
static constexpr long COMPLETION_WAIT_TIMEOUT_NS = 100000000;

//------------------------------------------------------------------------------

// An otherwise idle ring keeps the shared SQPOLL thread alive independently of its users.
class SharedURingPollThread
{
public:
    SharedURingPollThread()
    {
        io_uring_params params{};
        params.flags = IORING_SETUP_SQPOLL;
        int ret = io_uring_queue_init_params(1, &ring, &params);
        if (ret != 0)
            throwStringExceptionV(JLIBERR_SystemFailedToInitializeIoUringQueueErrorCode, "Failed to initialize shared io_uring polling thread: error code %d", ret);
        io_uring_ring_dontfork(&ring);
    }

    ~SharedURingPollThread()
    {
        io_uring_queue_exit(&ring);
    }

    int queryFd() const { return ring.ring_fd; }

private:
    io_uring ring;
};

static std::shared_ptr<SharedURingPollThread> getSharedURingPollThread()
{
    static CriticalSection crit{SYNC_LOCATION};
    static std::weak_ptr<SharedURingPollThread> shared;
    {
        CriticalBlock block(crit);
        if (auto existing = shared.lock())
            return existing;
    }

    // Create outside the lock: queue setup/teardown can block. Concurrent creators use the first published ring.
    auto candidate = std::make_shared<SharedURingPollThread>();
    std::shared_ptr<SharedURingPollThread> result;
    {
        CriticalBlock block(crit);
        result = shared.lock();
        if (!result)
        {
            result = std::move(candidate);
            shared = result;
        }
    }
    return result;
}

URingProcessor::URingProcessor(const IPropertyTree * config)
{
    Owned<IPropertyTree> defaultConfig;
    if (!config)
    {
        defaultConfig.setown(createPTree("iouring"));
        config = defaultConfig;
    }
    unsigned queueDepth = config->getPropInt("@queueDepth", 128);
    bool polling = config->getPropBool("@poll", true);
    isMultiThreaded = true; // For now, always use multi-threaded mode - add a separate parameter to config it if required

    io_uring_params params;
    memset(&params, 0, sizeof(params));
    params.sq_entries = queueDepth;
    params.cq_entries = queueDepth*2;
    params.flags = IORING_SETUP_CQSIZE;
    if (polling)
        params.flags |= IORING_SETUP_SQPOLL;

    if (polling && config->getPropBool("@sharePollThread", false))
    {
        sharedPollThread = getSharedURingPollThread();
        params.wq_fd = sharedPollThread->queryFd();
        params.flags |= IORING_SETUP_ATTACH_WQ;
    }

    //The following causes an invalid parameter error - revisit later
    if (false)
    {
        bool interruptOnCompletion = config->getPropBool("@interruptOnCompletion", false);
        if (!interruptOnCompletion)
            params.flags |= IORING_SETUP_COOP_TASKRUN;
    }

    int ret = io_uring_queue_init_params(queueDepth, &ring, &params);
    if (ret != 0)
        throw MakeStringException(JLIBERR_SystemFailedToInitializeIoUringQueueErrorCode, "Failed to initialize io_uring queue: error code %d", ret);

    io_uring_ring_dontfork(&ring);
    alive = true;
}

io_uring_sqe * URingProcessor::allocRequest(CLeavableCriticalBlock & activeBlock)
{
    bool submittedPending = false;
    for (unsigned retryCount = 0; ; retryCount++)
    {
        io_uring_sqe *sqe = getSqe();
        if (sqe)
            return sqe;

        if (!submittedPending)
        {
            submittedPending = true;
            submitToRing();
        }

        if (retryCount >= MAX_SQE_RETRIES)
        {
            OERRLOG("SQE allocation failed after %u retries", MAX_SQE_RETRIES);
            throw MakeStringException(JLIBERR_SystemIOUringQueueExhausted,
                "io_uring SQE allocation failed after %u retries", MAX_SQE_RETRIES);
        }

        MilliSleep(IOURING_RETRY_DELAY_MS);
    }
}

void URingProcessor::submitToRing()
{
    for (unsigned retryCount = 0; ; retryCount++)
    {
        int ret = submitRing();
        if (ret >= 0)
            return;

        int err = -ret;
        if ((err == EINTR || err == EAGAIN) && retryCount < MAX_SUBMIT_RETRIES)
        {
            if (err == EAGAIN)
                MilliSleep(IOURING_RETRY_DELAY_MS);
            continue;
        }

        OERRLOG("io_uring_submit failed with %d (%s) after %u retries", err, strerror(err), retryCount);
        submissionFailed = true;
        return;
    }
}

bool URingProcessor::dequeueCompletion(CompletionResponse & response)
{
    if (aborting)
        return false;

    struct io_uring_cqe *cqe;
    __kernel_timespec timeout{0, COMPLETION_WAIT_TIMEOUT_NS};
    if (io_uring_wait_cqe_timeout(&ring, &cqe, &timeout) != 0)
        return false;

    response.callback = static_cast<IAsyncCallback *>(io_uring_cqe_get_data(cqe));
    response.result = cqe->res;
    // Multishot callbacks need F_MORE to know whether the operation is still active.
    response.flags = cqe->flags;
    io_uring_cqe_seen(&ring, cqe);
    
    // Skip callbacks that are just sentinel values (from cancel operations)
    if (reinterpret_cast<uintptr_t>(response.callback) == CANCEL_SENTINEL)
        return false;
    
    return true;
}

static void invokeCompletionCallback(CompletionResponse & response)
{
    try
    {
        if (response.callback->onAsyncComplete(response.result, response.flags))
            response.callback->afterCompletion();
    }
    catch (IException * e)
    {
        Owned<IException> owned = e;
        EXCLOG(owned, "Exception in io_uring completion callback");
    }
    catch (...)
    {
        OERRLOG("Unknown exception in io_uring completion callback");
    }
}

void URingProcessor::enqueueCallbackCommand(IAsyncCallback & callback)
{
    CLeavableCriticalBlock block(requestCrit, isMultiThreaded);

    io_uring_sqe * sqe = allocRequest(block);
    /* Setup a nop operation - should be called back immediately */
    io_uring_prep_nop(sqe);
    /* Set user data */
    io_uring_sqe_set_data(sqe, &callback);

    submitRequests();
}

void URingProcessor::enqueueCallbackCommands(const std::vector<IAsyncCallback *> & callbacks)
{
    CLeavableCriticalBlock block(requestCrit, isMultiThreaded);

    for (IAsyncCallback * callback : callbacks)
    {
        io_uring_sqe * sqe = allocRequest(block);

        /* Setup a nop operation - should be called back immediately */
        io_uring_prep_nop(sqe);
        /* Set user data */
        io_uring_sqe_set_data(sqe, callback);
    }

    submitRequests();
}


void URingProcessor::enqueueSocketConnect(ISocket * socket, const struct sockaddr * addr, size32_t addrlen, IAsyncCallback & callback)
{
    CLeavableCriticalBlock block(requestCrit, isMultiThreaded);

    io_uring_sqe * sqe = allocRequest(block);

    int socketfd = socket->OShandle();
    //Need to execute some contents of pre_connect
    //Need to add a method inside ISocket that creates an object to manage the connection
    //and calls the final call back once the socket connected
    io_uring_prep_connect(sqe, socketfd, addr, addrlen);

    io_uring_sqe_set_data(sqe, &callback);
    //On completion, need to process the equivalent of ISocket::post_connect()

    submitRequests();
}

void URingProcessor::enqueueSocketRead(ISocket * socket, void * buf, size32_t len, IAsyncCallback & callback)
{
    CLeavableCriticalBlock block(requestCrit, isMultiThreaded);

    io_uring_sqe * sqe = allocRequest(block);
    offset_t offset = 0;
    if (isFixedBuffer(len, buf))
    {
        size32_t memoryOffset = (const byte *)buf - startLockedMemory;
        unsigned bufferIndex = memoryOffset / oneGB;
        io_uring_prep_read_fixed(sqe, socket->OShandle(), buf, len, offset, bufferIndex);
    }
    else
        io_uring_prep_read(sqe, socket->OShandle(), buf, len, offset);

    io_uring_sqe_set_data(sqe, &callback);

    submitRequests();
}

void URingProcessor::enqueueSocketWrite(ISocket * socket, const void * buf, size32_t len, IAsyncCallback & callback)
{
    CLeavableCriticalBlock block(requestCrit, isMultiThreaded);

    io_uring_sqe * sqe = allocRequest(block);
    offset_t offset = 0;
    if (isFixedBuffer(len, buf))
    {
        size32_t memoryOffset = (const byte *)buf - startLockedMemory;
        unsigned bufferIndex = memoryOffset / oneGB;
        io_uring_prep_write_fixed(sqe, socket->OShandle(), buf, len, offset, bufferIndex);
    }
    else
        io_uring_prep_write(sqe, socket->OShandle(), buf, len, offset);

    io_uring_sqe_set_data(sqe, &callback);

    submitRequests();
}

void URingProcessor::enqueueSocketWriteMany(ISocket * socket, const iovec * buffers, unsigned numBuffers, IAsyncCallback & callback)
{
    CLeavableCriticalBlock block(requestCrit, isMultiThreaded);

    io_uring_sqe * sqe = allocRequest(block);

    offset_t offset = 0;
    unsigned flags = 0;
    io_uring_prep_writev2(sqe, socket->OShandle(), buffers, numBuffers, offset, flags);

    io_uring_sqe_set_data(sqe, &callback);

    submitRequests();
}

void URingProcessor::enqueueSocketAccept(ISocket * socket, IAsyncCallback & callback)
{
    CLeavableCriticalBlock block(requestCrit, isMultiThreaded);

    io_uring_sqe * sqe = allocRequest(block);

    int socketfd = socket->OShandle();
    // Use single-shot accept - this will accept one connection then complete
    io_uring_prep_accept(sqe, socketfd, nullptr, nullptr, 0);

    io_uring_sqe_set_data(sqe, &callback);

    submitRequests();
}

void URingProcessor::enqueueSocketMultishotAccept(ISocket * socket, IAsyncCallback & callback)
{
    CLeavableCriticalBlock block(requestCrit, isMultiThreaded);

    io_uring_sqe * sqe = allocRequest(block);

    int socketfd = socket->OShandle();
    // Use multishot accept - this will keep accepting connections until cancelled or an error occurs
    io_uring_prep_multishot_accept(sqe, socketfd, nullptr, nullptr, 0);

    io_uring_sqe_set_data(sqe, &callback);

    submitRequests();
}

void URingProcessor::cancelAccept(ISocket * socket)
{
    CLeavableCriticalBlock block(requestCrit, isMultiThreaded);

    io_uring_sqe * sqe = allocRequest(block);

    int socketfd = socket->OShandle();
    // Cancel all accept operations for this socket
    // This will generate completions:
    // 1. One for the cancel operation itself (with the sentinel callback, which is discarded)
    // 2. One for the cancelled multishot accept (with its original callback and -ECANCELED result)
    // Note: With IORING_ASYNC_CANCEL_ALL, if there are multiple operations on this FD, each will get -ECANCELED
    io_uring_prep_cancel_fd(sqe, socketfd, IORING_ASYNC_CANCEL_ALL);

    // Use a sentinel value for the cancel operation's own completion
    // This completion will be discarded in dequeueCompletion()
    io_uring_sqe_set_data(sqe, (void *)CANCEL_SENTINEL);

    submitRequests();
}

//NOTE: Use MADV_DONTFORK on the roxie mem, and align the databuffer blocks on 512B boundary, so it can be used with O_DIRECT
bool URingProcessor::isFixedBuffer(size32_t len, const void * buf) const
{
    if (!startLockedMemory)
        return false;

    //MORE: Check that the buffer does not overlap a 1GB boundary
    const byte * start = static_cast<const byte *>(buf);
    return (start >= startLockedMemory) && (start + len <= endLockedMemory);
}

void URingProcessor::lockMemory(const void * buffer, size_t len)
{
    //Blocks of memory can only be registered in multiples of 1GB
    unsigned numBlocks = (len + oneGB - 1) / oneGB;
    iovec * iov = new iovec[numBlocks];

    DBGLOG("Locking memory: %p, length: %zu", buffer, len);
    for (unsigned i = 0; i < numBlocks; i++)
    {
        iov[i].iov_base = (void *)((memsize_t)buffer + i * oneGB);
        iov[i].iov_len = oneGB;
    }
    //Correct the length of the last block
    if ((len % oneGB) != 0)
        iov[numBlocks - 1].iov_len = len % oneGB;

    DBGLOG("Calling io_uring_register with %u blocks", numBlocks);
    int ret = io_uring_register(ring.ring_fd, IORING_REGISTER_BUFFERS, iov, numBlocks);
    delete [] iov;

    DBGLOG("io_uring_register returned %d", ret);
    if (ret == 0)
    {
        DBGLOG("Successfully registered memory with io_uring");
        startLockedMemory = static_cast<const byte *>(buffer);
        endLockedMemory = startLockedMemory + len;
    }
    else
        OERRLOG("Failed to register memory with io_uring: error code %d", ret);
}

void URingProcessor::processCompletions()
{
    while (io_uring_cq_ready(&ring) != 0)
    {
        CompletionResponse response;
        if (dequeueCompletion(response))
            invokeCompletionCallback(response);
    }
}


void URingProcessor::terminate()
{
    if (!alive)
        return;

    alive = false;

    io_uring_queue_exit(&ring);
    sharedPollThread.reset();
}


//------------------------------------------------------------------------------

// URingThreadedProcessor is a URingProcessor with a thread for processing completion events
class TerminateCompletionThreadAction final : public IAsyncCallback
{
public:
    TerminateCompletionThreadAction(std::atomic<bool> & _aborting) : aborting(_aborting) {}
    virtual bool onAsyncComplete(int result) override
    {
        aborting = true;
        return false;  // Don't free this object
    };
private:
    std::atomic<bool> & aborting;
};


class URingCompletionThread : public Thread
{
public:
    URingCompletionThread(URingProcessor & _processor) : Thread("URingCompletionThread"), processor(_processor)
    {
    }

    int run() override
    {
        while (!processor.isAborting())
        {
            CompletionResponse response;
            if (processor.dequeueCompletion(response))
            {
                ProTraceTaskScopeTracker scope(EventTask::Processing);
                invokeCompletionCallback(response);
            }
        }
        return 0;
    }

private:
    URingProcessor & processor;
};

// This class has a thread for processing completion events
class URingThreadedProcessor final : public URingProcessor
{
public:
    URingThreadedProcessor(const IPropertyTree * config) : URingProcessor(config), completionThread(*this)
    {
        completionThread.start(false);
    }

    virtual void checkForCompletions() override
    {
        //This is performed on another thread, adding a check on a different thread will introduce thread contention
    }

    virtual void submitRequests() override
    {
        /* Finally, submit all the requests */
        submitToRing();
    }

    virtual void terminate() override
    {
        if (!alive)
            return;

        TerminateCompletionThreadAction action(aborting);
        if (submissionFailed)
            aborting = true;
        else
        {
            try
            {
                enqueueCallbackCommand(action);
            }
            catch (IException * _e)
            {
                Owned<IException> e = _e;
                StringBuffer msg;
                e->errorMessage(msg);
                OERRLOG("Failed to enqueue io_uring completion-thread shutdown wakeup: %s", msg.str());
                aborting = true;
            }
            catch (...)
            {
                OERRLOG("Unexpected failure enqueueing io_uring completion-thread shutdown wakeup");
                aborting = true;
            }

            if (submissionFailed)
                aborting = true;
        }

        completionThread.join();
        URingProcessor::terminate();
    }

protected:
    URingCompletionThread completionThread;
};


//------------------------------------------------------------------------------

// URingUnthreadedProcessor is a URingProcessor which checks for completion events each time a new event is completed.
class URingUnthreadedProcessor final : public URingProcessor
{
public:
    URingUnthreadedProcessor(const IPropertyTree * config) : URingProcessor(config)
    {
    }

    virtual void checkForCompletions() override
    {
        processCompletions();
    }

    virtual void submitRequests() override
    {
        submitToRing();

        //Then check for all existing completions
        processCompletions();
    }
};


//------------------------------------------------------------------------------

IAsyncProcessor * createURingProcessor(const IPropertyTree * config, bool threaded)
{
    try
    {
        if (threaded)
            return new URingThreadedProcessor(config);
        else
            return new URingUnthreadedProcessor(config);
    }
    catch (IException * _e)
    {
        Owned<IException> e = _e;
        EXCLOG(e, "Failed to create URing processor");
        return nullptr;
    }
}

IAsyncProcessor * createURingProcessorIfEnabled(const IPropertyTree * config, bool threaded)
{
    if (config && config->getPropBool("@disabled", false))
    {
        DBGLOG("io_uring disabled via iouring/@disabled configuration");
        return nullptr;
    }

    // Check component configuration for io_uring setting
    try
    {
        Owned<IPropertyTree> componentConfig = getComponentConfigSP();
        if (componentConfig)
        {
            bool enabled = componentConfig->getPropBool("expert/@useIOUring", true);
            if (!enabled)
            {
                DBGLOG("io_uring disabled via component expert/@useIOUring configuration");
                return nullptr;
            }
        }
    }
    catch (...)
    {
        // If config is not available, proceed with default behavior
    }
    
    return createURingProcessor(config, threaded);
}


#else

// Lib uring is only supported on Linux and FreeBSD
IAsyncProcessor * createURingProcessor(const IPropertyTree * config, bool threaded)
{
    return nullptr;
}

IAsyncProcessor * createURingProcessorIfEnabled(const IPropertyTree * config, bool threaded)
{
    return nullptr;
}

#endif
