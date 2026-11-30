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

// Internal declaration of the io_uring processor base class, shared between jiouring.cpp
// and the unit tests (which derive a test-only processor from it).

#ifndef JIOURING_IPP
#define JIOURING_IPP

#include "jiouring.hpp"
#include "jmutex.hpp"

#include <memory>

#if defined(__linux__) || defined (__FreeBSD__)

#include <liburing.h>

class SharedURingPollThread;

struct CompletionResponse
{
    IAsyncCallback * callback;
    int result;
    unsigned flags;
};

class jlib_decl URingProcessor : public CInterfaceOf<IAsyncProcessor>
{
public:
    URingProcessor(const IPropertyTree * config);

    virtual ~URingProcessor() override
    {
        terminate();
    }

    virtual void beforeDispose() override
    {
        terminate();
    }
    virtual void terminate() override;

    virtual void enqueueCallbackCommand(IAsyncCallback & callback) override;
    virtual void enqueueCallbackCommands(const std::vector<IAsyncCallback *> & callbacks) override;
    virtual void enqueueSocketConnect(ISocket * socket, const struct sockaddr * addr, size32_t addrlen, IAsyncCallback & callback) override;
    virtual void enqueueSocketRead(ISocket * socket, void * buf, size32_t len, IAsyncCallback & callback) override;
    virtual void enqueueSocketWrite(ISocket * socket, const void * buf, size32_t len, IAsyncCallback & callback) override;
    virtual void enqueueSocketWriteMany(ISocket * socket, const iovec * buffers, unsigned numBuffers, IAsyncCallback & callback) override;
    virtual void enqueueSocketAccept(ISocket * socket, IAsyncCallback & callback) override;
    virtual void enqueueSocketMultishotAccept(ISocket * socket, IAsyncCallback & callback) override;
    virtual void cancelAccept(ISocket * socket) override;

    virtual void lockMemory(const void * buffer, size_t len) override;

    bool dequeueCompletion(CompletionResponse & response);
    bool isAborting() const { return aborting; }

protected:
    virtual void submitRequests() = 0;
    // Overridable so tests can simulate a full submission queue
    virtual io_uring_sqe * getSqe() { return io_uring_get_sqe(&ring); }
    // Overridable so tests can simulate transient and permanent submit errors
    virtual int submitRing() { return io_uring_submit(&ring); }

    io_uring_sqe * allocRequest(CLeavableCriticalBlock & activeBlock);
    void submitToRing();
    bool isFixedBuffer(size32_t len, const void * buf) const;
    void processCompletions();

protected:
    CriticalSection requestCrit{SYNC_LOCATION};        // Protect against queuing two operations at the same time
    bool isMultiThreaded{true};         // If false, the critical section is not used
    bool alive{false};
    std::atomic<bool> aborting{false};
    std::atomic<bool> submissionFailed{false};
    io_uring ring;
    std::shared_ptr<SharedURingPollThread> sharedPollThread;
    const byte * startLockedMemory{nullptr};
    const byte * endLockedMemory{nullptr};

};

#endif // linux/FreeBSD

#endif
