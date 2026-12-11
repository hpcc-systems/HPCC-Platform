/*##############################################################################

    HPCC SYSTEMS software Copyright (C) 2024 HPCC Systems®.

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

/*
 * File regression tests
 *
 */

#ifdef _USE_CPPUNIT
#include <memory>
#include <chrono>
#include <algorithm>
#include <functional>
#include <random>
#include <thread>

#include "jsem.hpp"
#include "jfile.hpp"
#include "jerror.hpp"
#include "jplane.hpp"
#include "jdebug.hpp"
#include "jset.hpp"
#include "rmtfile.hpp"
#include "jlzw.hpp"
#include "jqueue.hpp"
#include "jregexp.hpp"
#include "jsecrets.hpp"
#include "jutil.hpp"
#include "junicode.hpp"
#include "jstream.hpp"
#include "jcrc.hpp"

#include "thorread.hpp"
#include "thorwrite.hpp"
#include "thorcommon.hpp"   // createRowStream, IExtRowStream, IRowInterfaces
#include "eclhelper.hpp"    // IOutputMetaData, ISourceRowPrefetcher, ARowBuilder, etc.

#include "opentelemetry/sdk/common/attribute_utils.h"
#include "opentelemetry/sdk/resource/resource.h"

#include "unittests.hpp"

static constexpr byte zeros[0x100000] = { 0 };

bool createTestBufferedInputStream(Shared<IBufferedSerialInputStream> & inputStream, Shared<IFileIO> & inputfileio, IFile * inputFile, const IPropertyTree * providerOptions)
{
    if (providerOptions->getPropBool("@null"))
    {
        inputfileio.setown(createNullFileIO());
        inputStream.setown(createBufferedInputStream(inputfileio, providerOptions));
        return true;
    }
    return createBufferedInputStream(inputStream, inputfileio, inputFile, providerOptions);
}

bool createTestBufferedOutputStream(Shared<IBufferedSerialOutputStream> & outputStream, Shared<IFileIO> & outputfileio, IFile * outputFile, const IPropertyTree * providerOptions)
{
    if (providerOptions->getPropBool("@null"))
    {
        outputfileio.setown(createNullFileIO());
        outputStream.setown(createBufferedOutputStream(outputfileio, providerOptions));
        return true;
    }
    return createBufferedOutputStream(outputStream, outputfileio, outputFile, providerOptions);
}

class JlibFileTestBase : public CppUnit::TestFixture
{
    const size_t recordCount;
    const size32_t compressorBlockSize;
    const offset_t compressWriteSize;

protected:
    JlibFileTestBase(size_t _recordCount, size32_t _compressorBlockSize, offset_t _compressWriteSize)
        : recordCount(_recordCount), compressorBlockSize(_compressorBlockSize), compressWriteSize(_compressWriteSize)
    {
    }

public:
    static constexpr const char * testFilename = "unittests_compressfile";
    void createCompressed()
    {
        Owned<IFile> file(createIFile(testFilename));
        Owned<IFileIO> io(createCompressedFileWriter(file, false, false, nullptr, COMPRESS_METHOD_LZ4, compressorBlockSize, -1, IFEnone));

        constexpr size_t size = 1000;
        offset_t pos = 0;
        for (unsigned i = 0; i < recordCount; i++)
        {
            byte temp[size];

            for (unsigned j = 0; j < size; j += 4)
            {
                temp[j] = (byte)j;
                temp[j+1] = (byte)j+1;
                temp[j+2] = (byte)j+2;
                temp[j+3] = (byte)random();
            }

            io->write(pos, size, temp);
            pos += size;
        }
        DBGLOG("Compressed file size = %llu -> %llu", pos, file->size());
    }
    void createCompressedAppend()
    {
        Owned<IFile> file(createIFile(testFilename));

        constexpr size_t size = 1000;
        offset_t pos = 0;
        for (unsigned i = 0; i < recordCount; i++)
        {
            bool append = (i != 0);
            Owned<IFileIO> io(createCompressedFileWriter(file, append, false, nullptr, COMPRESS_METHOD_LZ4, compressorBlockSize, -1, IFEnone));

            byte temp[size];

            for (unsigned j = 0; j < size; j += 4)
            {
                temp[j] = (byte)j;
                temp[j+1] = (byte)j+1;
                temp[j+2] = (byte)j+2;
                temp[j+3] = (byte)random();
            }

            io->write(pos, size, temp);
            pos += size;
        }
        DBGLOG("Compressed file size = %llu -> %llu", pos, file->size());
    }
    void readCompressed(bool errorExpected, size32_t ioBufferSize = useDefaultIoBufferSize)
    {
        bool success = false;
        CCycleTimer timer;
        try
        {
            Owned<IFile> file(createIFile(testFilename));
            Owned<IFileIO> io(createCompressedFileReader(file, nullptr, useDefaultIoBufferSize, false, IFEnone));

            constexpr size_t size = 1000;
            offset_t pos = 0;
            for (unsigned i = 0; i < recordCount; i++)
            {
                byte temp[size];

                io->read(pos, size, temp);

                for (unsigned j = 0; j < size; j += 4)
                {
                    CPPUNIT_ASSERT_EQUAL(temp[j], (byte)j);
                    CPPUNIT_ASSERT_EQUAL(temp[j+1], (byte)(j+1));
                }

                pos += size;
            }

            DBGLOG("Read compressed file (%u) in %u ms", ioBufferSize, timer.elapsedMs());
            success = true;
        }
        catch (IException *e)
        {
            if (errorExpected)
            {
                DBGLOG(e, "Expected error reading compressed file:");
            }
            else
            {
                StringBuffer msg("Unexpected error reading compressed file:");
                e->errorMessage(msg);
                CPPUNIT_FAIL(msg.str());
            }
            e->Release();
        }
        if (success && errorExpected)
            CPPUNIT_FAIL("Expected error reading compressed file");
    }
    void read(offset_t offset, size32_t size, void * data)
    {
        Owned<IFile> file(createIFile(testFilename));
        Owned<IFileIO> io(file->open(IFOread));
        io->read(offset, size, data);
    }
    void write(offset_t offset, size32_t size, void * data)
    {
        Owned<IFile> file(createIFile(testFilename));
        Owned<IFileIO> io(file->open(IFOwrite));
        io->write(offset, size, data);
    }
    void testCompressed()
    {
        const size32_t corruptionSize = compressorBlockSize ? compressorBlockSize : sizeof(zeros);
        createCompressed();
        readCompressed(false);
        readCompressed(false, 0x400000);

        // patch the file with zeroes in various places, retest

        write(0, corruptionSize, (void *)zeros);
        readCompressed(true);

        createCompressed();
        write(0x10000, corruptionSize, (void *)zeros);
        readCompressed(true);

        createCompressed();
        write(0x9000, corruptionSize, (void *)zeros);
        readCompressed(true);

        //Test the second block being corrupted with zeros
        size32_t firstBlockSize = 0;
        createCompressed();
        read(4, sizeof(firstBlockSize), &firstBlockSize);
        write(8+firstBlockSize, corruptionSize, (void *)zeros);
        readCompressed(true);

        //Test the data after the second block being corrupted with zeros
        createCompressed();
        read(4, sizeof(firstBlockSize), &firstBlockSize);
        write(8+4+firstBlockSize, corruptionSize, (void *)zeros);
        readCompressed(true);

        //Test the second block being corrupted to an invalid size
        size32_t newSize = 1;
        createCompressed();
        read(4, sizeof(firstBlockSize), &firstBlockSize);
        write(8+firstBlockSize, sizeof(newSize), &newSize);
        readCompressed(true);
    }
    void testAppendCompressed()
    {
        createCompressedAppend();
        readCompressed(false);
        readCompressed(false, 0x400000);
        readCompressed(false, 0x4000000);
    }

    void testCompressWrite(const char * srcFilename, offset_t sizeToWrite, CompressionMethod compMethod)
    {
        Owned<IFile> srcFile(createIFile(srcFilename));
        if (!srcFile->exists())
            return;

        offset_t srcSize = srcFile->size();
        Owned<IFileIO> srcIO(srcFile->open(IFOread));
        Owned<IFileIOStream> srcStream(createBufferedIOStream(srcIO, 0x100000));

        std::mt19937 randomGenerator; // Use the default seed, do not re-initialize

        CCycleTimer timer;
        Owned<IFile> file(createIFile(testFilename));
        Owned<IFileIO> io(createCompressedFileWriter(file, false, false, nullptr, compMethod, 0x10000, -1, IFEnone));

        offset_t offset = 0;
        constexpr size32_t maxReadSize = 0x20000;
        MemoryAttr buffer(maxReadSize);
        while (offset < sizeToWrite)
        {
            offset_t thisSize = randomGenerator() % 0x20000;
            offset_t thisOffset = randomGenerator() % (srcSize - thisSize);

            srcStream->seek(thisOffset, IFSbegin);
            srcStream->read(thisSize, buffer.mem());
            io->write(offset, thisSize, buffer.mem());
            offset += thisSize;
        }
        io->flush();
        io->close();

        //MORE: Also write uncompressed and compare the contents.

        DBGLOG("Compressed %s file size = %llu -> %llu took %ums", translateFromCompMethod(compMethod), sizeToWrite, file->size(), timer.elapsedMs());
    }

    void testCompressWrite()
    {
        const char * sampleSrc = "/home/gavin/dev/hpcc/testing/regress/download/pge0112.txt";
        testCompressWrite(sampleSrc, compressWriteSize, COMPRESS_METHOD_LZ4);
        testCompressWrite(sampleSrc, compressWriteSize, COMPRESS_METHOD_LZ4HC3);
        testCompressWrite(sampleSrc, compressWriteSize, COMPRESS_METHOD_LZW);
        testCompressWrite(sampleSrc, compressWriteSize, COMPRESS_METHOD_ZSTDS);
        testCompressWrite(sampleSrc, compressWriteSize, COMPRESS_METHOD_ZSTD);
    }

    void cleanup()
    {
        Owned<IFile> file(createIFile(testFilename));
        file->remove();
    }
};

// Smaller blocks retain multi-block corruption coverage without large padded append files.
class JlibFileTest : public JlibFileTestBase
{
public:
    JlibFileTest() : JlibFileTestBase(1000, 0x10000, 0x100000)
    {
    }

    CPPUNIT_TEST_SUITE(JlibFileTest);
        CPPUNIT_TEST(testCompressed);
        CPPUNIT_TEST(testAppendCompressed);
        CPPUNIT_TEST(testCompressWrite);
        CPPUNIT_TEST(cleanup);
    CPPUNIT_TEST_SUITE_END();
};

CPPUNIT_TEST_SUITE_REGISTRATION( JlibFileTest );
CPPUNIT_TEST_SUITE_NAMED_REGISTRATION( JlibFileTest, "JlibFileTest" );

class JlibFileStressTest : public JlibFileTestBase
{
public:
    JlibFileStressTest() : JlibFileTestBase(10000, 0, 0x10000000)
    {
    }

    CPPUNIT_TEST_SUITE(JlibFileStressTest);
        CPPUNIT_TEST(testCompressed);
        CPPUNIT_TEST(testAppendCompressed);
        CPPUNIT_TEST(testCompressWrite);
        CPPUNIT_TEST(cleanup);
    CPPUNIT_TEST_SUITE_END();
};

CPPUNIT_TEST_SUITE_REGISTRATION( JlibFileStressTest );
CPPUNIT_TEST_SUITE_NAMED_REGISTRATION( JlibFileStressTest, "JlibFileStressTest" );

#ifndef _WIN32
class JlibWriteSyncCacheTest : public CppUnit::TestFixture
{
public:
    CPPUNIT_TEST_SUITE(JlibWriteSyncCacheTest);
        CPPUNIT_TEST(testSnapshotExpiryAndRepublish);
        CPPUNIT_TEST(testMultiEntrySelectiveExpiry);
        CPPUNIT_TEST(testConcurrentStress);
        CPPUNIT_TEST(testPrematureReadEOF);
        CPPUNIT_TEST(testOpenSettlesMissingPart);
        CPPUNIT_TEST(testOpenSettlesTruncatedPart);
        CPPUNIT_TEST(testOpenTimesOut);
        CPPUNIT_TEST(testSizeMismatchAndCapturedExpiry);
    CPPUNIT_TEST_SUITE_END();

public:
    // 'short' entries are the ones we deliberately let expire; 'long' entries must stay live for the whole
    // test. The wide gap keeps both robust on slow single-core containers, and waitUntilExpired waits on the
    // same monotonic deadline the cache uses, so it cannot report a premature expiry.
    static constexpr unsigned shortMarginSecs = 3;
    static constexpr unsigned longMarginSecs = 600;
    // recoveryMarginMs only bounds a regression (the open would otherwise wait it out); recovery takes recoveryDelayMs.
    static constexpr unsigned recoveryMarginMs = 10000;
    static constexpr unsigned recoveryDelayMs = 300;
    static constexpr unsigned timeoutMarginMs = 1000;

    void setUp() { resetWriteSyncStateForTest(); }
    void tearDown() { resetWriteSyncStateForTest(); }

    // Runs fn on a background thread after delayMs, joining on destruction.
    class DelayedAction
    {
    public:
        DelayedAction(unsigned delayMs, std::function<void()> fn)
            : thread([this, delayMs, fn]() { std::this_thread::sleep_for(std::chrono::milliseconds(delayMs)); started = true; fn(); })
        {
        }
        ~DelayedAction() { thread.join(); }
        bool hasStarted() const { return started; }
    private:
        std::atomic<bool> started{false};
        std::thread thread;
    };

    // Note a single part, returning its deadline.
    unsigned __int64 noteMs(const char * path, offset_t size, bool compressed, unsigned marginMs)
    {
        unsigned __int64 deadline = writeSyncNowMs() + marginMs;
        noteWriteSyncFiles({ WriteSyncFileInfo{path, size, compressed} }, deadline);
        return deadline;
    }
    unsigned __int64 note(const char * path, offset_t size, bool compressed, unsigned marginSecs)
    {
        return noteMs(path, size, compressed, marginSecs * 1000);
    }

    void assertWriteSyncError(int expectedCode, const std::function<void()> &op)
    {
        int errorCode = 0;
        try
        {
            op();
        }
        catch (IException *exception)
        {
            errorCode = exception->errorCode();
            exception->Release();
        }
        CPPUNIT_ASSERT_EQUAL(expectedCode, errorCode);
    }

    // Assert a part is live and reports exactly the metadata it was noted with.
    void assertLive(const char * path, offset_t size, bool compressed)
    {
        WriteSyncDetails writeSync;
        getFileWriteSyncDetails(path, writeSync);
        CPPUNIT_ASSERT(writeSync.queryRemainingMs() > 0);
        CPPUNIT_ASSERT_EQUAL(size, writeSync.expectedSize);
        CPPUNIT_ASSERT_EQUAL(compressed, writeSync.compressed);
    }

    // Assert a part reports no remaining delay (expired or absent).
    void assertNoDelay(const char * path)
    {
        WriteSyncDetails writeSync;
        getFileWriteSyncDetails(path, writeSync);
        CPPUNIT_ASSERT(!writeSync.isTracked());
    }

    // A reader opened on a tracked part captures the published size and deadline at open, and uses them to
    // detect a short read (premature EOF) within the deadline:
    //  - the file is complete at open, so a full read returns all 8 bytes, and reads at/after the published
    //    EOF (offsets 8 and 9) return 0 without error - reaching the real end is not a premature EOF.
    //  - the file is then truncated to 4 bytes and the cache is reset, proving the open handle relies on the
    //    details it captured rather than on a live cache lookup.
    //  - short reads that end before the published size (2+8 and 4+1) throw JLIBERR_FileWriteSyncPrematureEOF.
    //  - reads that are fully satisfied (2+2) or are zero length are returned as normal.
    //  - a fresh open after the reset is untracked, so it simply reads the 4 bytes that are present.
    void testPrematureReadEOF()
    {
        StringBuffer filename;
        Owned<IFileIO> writer = createUniqueFile(nullptr, "unittests_writeSyncEOF", "tmp", filename);
        Owned<IFile> file = createIFile(filename);
        writer->write(0, 8, "abcdefgh");
        note(filename, 8, false, longMarginSecs);
        Owned<IFileIO> reader = file->open(IFOread);
        char buffer[16];
        CPPUNIT_ASSERT_EQUAL((size32_t)8, reader->read(0, sizeof(buffer), buffer));
        CPPUNIT_ASSERT_EQUAL((size32_t)0, reader->read(8, sizeof(buffer), buffer));
        CPPUNIT_ASSERT_EQUAL((size32_t)0, reader->read(9, sizeof(buffer), buffer));
        writer->setSize(4);
        resetWriteSyncStateForTest();

        auto assertPrematureEOF = [&](offset_t pos, size32_t len)
        {
            assertWriteSyncError(JLIBERR_FileWriteSyncPrematureEOF, [&]() { reader->read(pos, len, buffer); });
        };
        assertPrematureEOF(2, 8);
        assertPrematureEOF(4, 1);
        CPPUNIT_ASSERT_EQUAL((size32_t)2, reader->read(2, 2, buffer));
        CPPUNIT_ASSERT_EQUAL((size32_t)0, reader->read(4, 0, buffer));

        Owned<IFileIO> untrackedReader = file->open(IFOread);
        CPPUNIT_ASSERT_EQUAL((size32_t)4, untrackedReader->read(0, sizeof(buffer), buffer));
        untrackedReader->close();
        reader->close();
        writer->close();
        file->remove();
    }

    // A tracked part that is missing at open must be waited for, rather than reported as not found:
    //  - the file is deleted and then noted as tracked with a published size of 8.
    //  - a background thread creates the file with 8 bytes after recoveryDelayMs.
    //  - open(IFOread) must block until the file appears at its full size, then return a valid reader.
    //  - recoveredAtOpen proves the open itself waited (the recovery had started before open returned), so a
    //    later size() call that settles on its own cannot mask a missing open-time wait.
    //  - the reader then reports the full published size.
    void testOpenSettlesMissingPart()
    {
        StringBuffer filename;
        Owned<IFileIO> writer = createUniqueFile(nullptr, "unittests_writeSyncMissing", "tmp", filename);
        writer->close();
        writer.clear();
        Owned<IFile> file = createIFile(filename);
        file->remove();
        noteMs(filename, 8, false, recoveryMarginMs);

        Owned<IFileIO> reader;
        bool recoveredAtOpen = false;
        {
            DelayedAction recover(recoveryDelayMs, [&]()
            {
                Owned<IFile> lateFile = createIFile(filename);
                Owned<IFileIO> late = lateFile->open(IFOcreate);
                late->write(0, 8, "abcdefgh");
                late->close();
            });
            reader.setown(file->open(IFOread));
            recoveredAtOpen = recover.hasStarted();
        }
        CPPUNIT_ASSERT(reader);
        CPPUNIT_ASSERT(recoveredAtOpen);
        CPPUNIT_ASSERT_EQUAL((offset_t)8, reader->size());
        reader->close();
        file->remove();
    }

    // A tracked part that is shorter than its published size at open must be waited for until it is complete:
    //  - the file holds only 4 bytes, but is noted as tracked with a published size of 8.
    //  - a background thread appends the remaining 4 bytes after recoveryDelayMs.
    //  - open(IFOread) must block until the file reaches its published size, rather than returning a handle
    //    to the partial file.
    //  - recoveredAtOpen proves the open itself waited, independently of any later size()/read() checks.
    //  - the reader then returns the complete content and reports the full published size.
    void testOpenSettlesTruncatedPart()
    {
        StringBuffer filename;
        Owned<IFileIO> writer = createUniqueFile(nullptr, "unittests_writeSyncTruncated", "tmp", filename);
        Owned<IFile> file = createIFile(filename);
        writer->write(0, 4, "abcd");
        noteMs(filename, 8, false, recoveryMarginMs);

        Owned<IFileIO> reader;
        bool recoveredAtOpen = false;
        {
            DelayedAction recover(recoveryDelayMs, [&]() { writer->write(4, 4, "efgh"); });
            reader.setown(file->open(IFOread));
            recoveredAtOpen = recover.hasStarted();
        }
        CPPUNIT_ASSERT(reader);
        CPPUNIT_ASSERT(recoveredAtOpen);
        char buffer[16];
        CPPUNIT_ASSERT_EQUAL((size32_t)8, reader->read(0, sizeof(buffer), buffer));
        CPPUNIT_ASSERT(memcmp(buffer, "abcdefgh", 8) == 0);
        CPPUNIT_ASSERT_EQUAL((offset_t)8, reader->size());
        reader->close();
        writer->close();
        file->remove();
    }

    // A tracked part that never settles within its deadline must fail in the right way:
    //  - truncated: the file holds 4 bytes but is published as 8 and never grows. open(IFOread) waits out the
    //    deadline and then throws JLIBERR_FileWriteSyncPhysicalSizeMismatch, rather than returning a handle
    //    to the partial file.
    //  - missing: the file is removed, noted again, and never reappears. open(IFOread) waits out the deadline
    //    and then returns null (not found), never a size mismatch.
    //  - the elapsed time check proves the missing case actually waited, rather than failing immediately.
    void testOpenTimesOut()
    {
        StringBuffer filename;
        Owned<IFileIO> writer = createUniqueFile(nullptr, "unittests_writeSyncTimeout", "tmp", filename);
        Owned<IFile> file = createIFile(filename);
        writer->write(0, 4, "abcd");
        noteMs(filename, 8, false, timeoutMarginMs);
        assertWriteSyncError(JLIBERR_FileWriteSyncPhysicalSizeMismatch, [&]() { Owned<IFileIO> reader = file->open(IFOread); });
        writer->close();
        file->remove();

        noteMs(filename, 8, false, timeoutMarginMs);
        CCycleTimer timer;
        Owned<IFileIO> missing = file->open(IFOread);
        CPPUNIT_ASSERT(!missing);
        CPPUNIT_ASSERT(timer.elapsedMs() >= timeoutMarginMs / 2);
    }

    // size() on a tracked handle validates against the published size until the deadline captured at open
    // expires; afterwards size() and read() report the real (short) file:
    //  - the file is complete (8 bytes) at open, so the open succeeds immediately.
    //  - the file is then truncated to 4 bytes, so size() waits out the remaining deadline and throws
    //    JLIBERR_FileWriteSyncPhysicalSizeMismatch.
    //  - once the captured deadline has passed, the path is noted again with a long deadline. The open handle
    //    must ignore this, because it uses the deadline it captured at open rather than a live cache lookup.
    //  - so size() now returns the real size (4), a read returns the 4 bytes present, and a read at the real
    //    EOF returns 0, all without throwing.
    void testSizeMismatchAndCapturedExpiry()
    {
        StringBuffer filename;
        Owned<IFileIO> writer = createUniqueFile(nullptr, "unittests_writeSyncSize", "tmp", filename);
        Owned<IFile> file = createIFile(filename);
        writer->write(0, 8, "abcdefgh");
        unsigned __int64 deadline = noteMs(filename, 8, false, timeoutMarginMs);
        Owned<IFileIO> reader = file->open(IFOread);
        CPPUNIT_ASSERT(reader);
        writer->setSize(4);
        assertWriteSyncError(JLIBERR_FileWriteSyncPhysicalSizeMismatch, [&]() { reader->size(); });

        waitUntilExpired(deadline);
        note(filename, 8, false, longMarginSecs);
        char buffer[16];
        CPPUNIT_ASSERT_EQUAL((offset_t)4, reader->size());
        CPPUNIT_ASSERT_EQUAL((size32_t)4, reader->read(0, sizeof(buffer), buffer));
        CPPUNIT_ASSERT_EQUAL((size32_t)0, reader->read(4, 1, buffer));

        resetWriteSyncStateForTest();
        reader->close();
        writer->close();
        file->remove();
    }

    void waitUntilExpired(unsigned __int64 deadline)
    {
        // Wait until the cache itself would treat 'deadline' as passed: the loop exits on the same
        // writeSyncNowMs() check the cache uses, so the wait can never end early from the cache's point of view.
        while (writeSyncNowMs() < deadline)
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

    // A single cache entry goes through its full lifecycle:
    //  - a noted part is live and reports exactly the size and compressed flag it was noted with.
    //  - once its deadline passes, the lookup reports it as untracked (no remaining delay).
    //  - noting the same path again publishes a fresh snapshot, and the entry is live again with the new
    //    size and compressed flag, rather than any stale metadata from the expired entry.
    void testSnapshotExpiryAndRepublish()
    {
        static constexpr const char * path = "/var/lib/HPCCSystems/test/writeSync/single";
        unsigned __int64 deadline = note(path, 1234, true, shortMarginSecs);
        assertLive(path, 1234, true);

        waitUntilExpired(deadline);
        assertNoDelay(path);

        note(path, 4321, false, shortMarginSecs);
        assertLive(path, 4321, false);
    }

    // With several keys in the snapshot, each is looked up independently and expires on its own per-entry
    // deadline: the short entry expires while the long entry (which also sets the snapshot-wide
    // latestDeadlineMs, still in the future) stays live - proving neither gate short-circuits the other.
    void testMultiEntrySelectiveExpiry()
    {
        static constexpr const char * shortPath = "/var/lib/HPCCSystems/test/writeSync/multiShort";
        static constexpr const char * longPath = "/var/lib/HPCCSystems/test/writeSync/multiLong";
        unsigned __int64 shortDeadline = note(shortPath, 100, false, shortMarginSecs);
        note(longPath, 200, true, longMarginSecs);

        assertLive(shortPath, 100, false);
        assertLive(longPath, 200, true);

        waitUntilExpired(shortDeadline);
        assertNoDelay(shortPath);
        assertLive(longPath, 200, true);
    }

    // Stress test. Many readers hammer the lock-free read path while several writers
    // concurrently note/update entries, expire-prune, and swap in fresh snapshots. Each path has a fixed
    // (size, compressed) identity that every writer always reproduces, so any read that reports a live entry
    // MUST observe exactly that identity - so a torn/inconsistent snapshot swap, a partially published entry,
    // or a use-after-free of a retired snapshot shows up as a mismatch (run under TSAN/UBSAN for full value).
    void testConcurrentStress()
    {
        static constexpr unsigned numPaths = 64;
        static constexpr unsigned numReaders = 8;
        static constexpr unsigned numWriters = 3;
        static constexpr unsigned runMs = 1500;

        std::vector<std::string> paths;
        paths.reserve(numPaths);
        for (unsigned i = 0; i < numPaths; i++)
            paths.push_back(std::string("/var/lib/HPCCSystems/test/writeSync/stress/") + std::to_string(i));

        auto sizeFor = [](unsigned i) -> offset_t { return (offset_t)(1000 + i); };
        auto compressedFor = [](unsigned i) -> bool { return (i & 1) != 0; };

        std::atomic<bool> stop{false};
        std::atomic<bool> failed{false};

        auto reader = [&]()
        {
            std::mt19937 rng(std::random_device{}());
            while (!stop.load(std::memory_order_relaxed))
            {
                unsigned i = rng() % numPaths;
                WriteSyncDetails writeSync;
                getFileWriteSyncDetails(paths[i].c_str(), writeSync);
                if (writeSync.isTracked())
                {
                    if (writeSync.expectedSize != sizeFor(i) || writeSync.compressed != compressedFor(i))
                    {
                        failed.store(true, std::memory_order_relaxed);
                        stop.store(true, std::memory_order_relaxed);
                    }
                }
            }
        };

        auto writer = [&](unsigned seed)
        {
            std::mt19937 rng(seed);
            while (!stop.load(std::memory_order_relaxed))
            {
                std::vector<WriteSyncFileInfo> batch;
                unsigned batchSize = 1 + (rng() % 8);
                for (unsigned n = 0; n < batchSize; n++)
                {
                    unsigned i = rng() % numPaths;
                    batch.push_back(WriteSyncFileInfo{paths[i], sizeFor(i), compressedFor(i)});
                }
                // Mix short deadlines (which expire and get pruned mid-run) with longer-lived ones.
                unsigned marginSecs = (0 == (rng() % 4)) ? 1 : 30;
                noteWriteSyncFiles(batch, writeSyncNowMs() + (unsigned __int64)marginSecs * 1000);
                // Brief yield so the writer does not busy-spin and inflate CPU/log churn on shared CI runners,
                // while still exercising concurrent publish/read against the (hammered) lock-free reader.
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        };

        std::vector<std::thread> threads;
        for (unsigned r = 0; r < numReaders; r++)
            threads.emplace_back(reader);
        for (unsigned w = 0; w < numWriters; w++)
            threads.emplace_back(writer, 1 + w);

        std::this_thread::sleep_for(std::chrono::milliseconds(runMs));
        stop.store(true, std::memory_order_relaxed);
        for (auto &t : threads)
            t.join();

        CPPUNIT_ASSERT_MESSAGE("write-sync read observed an inconsistent snapshot entry", !failed.load());
    }
};

CPPUNIT_TEST_SUITE_REGISTRATION( JlibWriteSyncCacheTest );
CPPUNIT_TEST_SUITE_NAMED_REGISTRATION( JlibWriteSyncCacheTest, "JlibWriteSyncCacheTest" );
#endif

/*
 * Verifies storage API configuration defaults, expert overrides and cached snapshots
 * exposed by storage planes. Uses local property trees only; no Azure service is contacted.
 */
class JlibAzureAPIConfigTest : public CppUnit::TestFixture
{
public:
    CPPUNIT_TEST_SUITE(JlibAzureAPIConfigTest);
        CPPUNIT_TEST(testDefaultsAndOverrides);
        CPPUNIT_TEST(testCachedSnapshot);
        CPPUNIT_TEST(testStorageApiInfoConfig);
    CPPUNIT_TEST_SUITE_END();

    Owned<IPropertyTree> createPlaneConfig(const char * expertAttributes)
    {
        VStringBuffer xml("<plane name='retry-test' prefix='/tmp/retry-test' category='data'><storageapi>");
        if (expertAttributes)
            xml.appendf("<expert %s/>", expertAttributes);
        xml.append("</storageapi></plane>");
        return createPTreeFromXMLString(xml);
    }

    void testDefaultsAndOverrides()
    {
        Owned<IPropertyTree> defaultConfig = createPlaneConfig(nullptr);
        Owned<IStoragePlane> defaultPlane = createStoragePlane(defaultConfig);
        Owned<IStorageApiInfo> defaultApiInfo = defaultPlane->getStorageApiInfo();
        const StorageApiConfig & defaults = defaultApiInfo->queryAPIConfig();
        CPPUNIT_ASSERT_EQUAL(5U, defaults.maxRetries);
        CPPUNIT_ASSERT_EQUAL(1000U, defaults.retryDelayMs);
        CPPUNIT_ASSERT_EQUAL(30000U, defaults.maxRetryDelayMs);
        CPPUNIT_ASSERT_EQUAL(16U, defaults.parallelConcurrency);
        CPPUNIT_ASSERT_EQUAL(16U, defaults.parallelWriteConcurrency);
        CPPUNIT_ASSERT_EQUAL(4ULL * 1024 * 1024, defaults.parallelWriteChunkBytes);
        CPPUNIT_ASSERT(!defaults.traceEnabled);

        Owned<IPropertyTree> overrideConfig = createPlaneConfig("trace='true' parallelThresholdK='8192' parallelConcurrency='4' parallelChunkSizeK='2048' parallelInitialChunkSizeK='1024' maxRetries='8' retryDelayMs='2500' maxRetryDelayMs='45000' parallelWriteConcurrency='8' parallelWriteChunkSizeK='1024'");
        Owned<IStoragePlane> overridePlane = createStoragePlane(overrideConfig);
        Owned<IStorageApiInfo> overrideApiInfo = overridePlane->getStorageApiInfo();
        const StorageApiConfig & overrides = overrideApiInfo->queryAPIConfig();
        CPPUNIT_ASSERT(overrides.traceEnabled);
        CPPUNIT_ASSERT_EQUAL(8192ULL * 1024, overrides.parallelThresholdBytes);
        CPPUNIT_ASSERT_EQUAL(4U, overrides.parallelConcurrency);
        CPPUNIT_ASSERT_EQUAL(2048ULL * 1024, overrides.parallelChunkBytes);
        CPPUNIT_ASSERT_EQUAL(1024ULL * 1024, overrides.parallelInitialChunkBytes);
        CPPUNIT_ASSERT_EQUAL(8U, overrides.maxRetries);
        CPPUNIT_ASSERT_EQUAL(2500U, overrides.retryDelayMs);
        CPPUNIT_ASSERT_EQUAL(45000U, overrides.maxRetryDelayMs);
        CPPUNIT_ASSERT_EQUAL(8U, overrides.parallelWriteConcurrency);
        CPPUNIT_ASSERT_EQUAL(1024ULL * 1024, overrides.parallelWriteChunkBytes);

        Owned<IPropertyTree> numericBoolConfig = createPlaneConfig("trace='2'");
        Owned<IStoragePlane> numericBoolPlane = createStoragePlane(numericBoolConfig);
        Owned<IStorageApiInfo> numericBoolApiInfo = numericBoolPlane->getStorageApiInfo();
        CPPUNIT_ASSERT(numericBoolApiInfo->queryAPIConfig().traceEnabled);
    }

    void testCachedSnapshot()
    {
        Owned<IPropertyTree> config = createPlaneConfig("maxRetries='7'");
        Owned<IStoragePlane> originalPlane = createStoragePlane(config);
        config->setPropInt("storageapi/expert/@maxRetries", 9);

        Owned<IStorageApiInfo> originalApiInfo = originalPlane->getStorageApiInfo();
        CPPUNIT_ASSERT_EQUAL(7U, originalApiInfo->queryAPIConfig().maxRetries);

        Owned<IStoragePlane> replacementPlane = createStoragePlane(config);
        Owned<IStorageApiInfo> replacementApiInfo = replacementPlane->getStorageApiInfo();
        CPPUNIT_ASSERT_EQUAL(9U, replacementApiInfo->queryAPIConfig().maxRetries);
    }

    void testStorageApiInfoConfig()
    {
        Owned<IPropertyTree> config = createPlaneConfig("maxRetries='7' retryDelayMs='2500'");
        Owned<IStoragePlane> plane = createStoragePlane(config);
        Owned<IStorageApiInfo> apiInfo = plane->getStorageApiInfo();

        CPPUNIT_ASSERT_EQUAL(7U, apiInfo->queryAPIConfig().maxRetries);
        CPPUNIT_ASSERT_EQUAL(2500U, apiInfo->queryAPIConfig().retryDelayMs);
    }

};

CPPUNIT_TEST_SUITE_REGISTRATION(JlibAzureAPIConfigTest);
CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(JlibAzureAPIConfigTest, "JlibAzureAPIConfigTest");

class JlibConcurrentWriteSupportTest : public CppUnit::TestFixture
{
public:
    CPPUNIT_TEST_SUITE(JlibConcurrentWriteSupportTest);
        CPPUNIT_TEST(testConcurrentWriteSupport);
    CPPUNIT_TEST_SUITE_END();

    void testConcurrentWriteSupport()
    {
        START_TEST
        Owned<IPropertyTree> globalConfig = createPTreeFromXMLString(
            "<global><storage>"
            " <planes name='noseekmounted' category='data' prefix='/unittest/noseek/mounted'><expert concurrentWriteSupport='false'/></planes>"
            " <planes name='noseekseekable' category='data' prefix='/unittest/noseek/seekable'><expert concurrentWriteSupport='true'/></planes>"
            " <planes name='noseekdefault' category='data' prefix='/unittest/noseek/default'/>"
            " <planes name='noseeklegacy' category='data' prefix='/unittest/noseek/legacy' fromGroup='true'><expert concurrentWriteSupport='true'/></planes>"
            " <planes name='noseeklegacyunsupported' category='data' prefix='/unittest/noseek/legacyunsupported' fromGroup='true'><expert concurrentWriteSupport='false'/></planes>"
            " <planes name='noseekapi' category='remote' prefix='azureblob:noseekapi'><expert concurrentWriteSupport='false'/>"
            "  <storageapi type='azureblob' managed='true'><containers account='testaccount' name='testcontainer'/></storageapi>"
            " </planes>"
            "</storage></global>");
        Owned<IPropertyTree> savedComponentConfig = getComponentConfigSP().getClear();
        Owned<IPropertyTree> savedGlobalConfig = getGlobalConfigSP().getClear();
        COnScopeExit restoreConfig([&] { replaceComponentConfig(savedComponentConfig, savedGlobalConfig); });
        replaceComponentConfig(savedComponentConfig, globalConfig);

        const struct
        {
            const char *plane;
            bool expectedConcurrentWriteSupport;
            bool expectedNoSeek;
        } cases[] = {
            {"noseekmounted", false, true},
            {"noseekseekable", true, false},
            {"noseekdefault", !isContainerized(), isContainerized()},
            {"noseekapi", false, true},
            {"noseeklegacy", true, false},
            {"noseeklegacyunsupported", false, false},
        };
        for (const auto &test : cases)
        {
            CPPUNIT_ASSERT_EQUAL_MESSAGE(test.plane, test.expectedConcurrentWriteSupport, getConcurrentWriteSupported(test.plane));
            Owned<const IStoragePlane> plane = getDataStoragePlane(test.plane, false);
            CPPUNIT_ASSERT(plane);
            CPPUNIT_ASSERT_EQUAL_MESSAGE(test.plane, test.expectedNoSeek, shouldUseNoSeekIndexBuild(plane.get()));
        }
        END_TEST
    }
};

CPPUNIT_TEST_SUITE_REGISTRATION(JlibConcurrentWriteSupportTest);
CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(JlibConcurrentWriteSupportTest, "JlibConcurrentWriteSupportTest");


// This atomic is incremented to allow the writing thread to perform work in parallel with disk output
std::atomic<unsigned> toil{0};
class JlibStreamTest : public CppUnit::TestFixture
{
public:
    CPPUNIT_TEST_SUITE(JlibStreamTest);
        CPPUNIT_TEST(testStreamOptions);
        CPPUNIT_TEST(cleanup);
    CPPUNIT_TEST_SUITE_END();

    static constexpr const char * testFilename = "unittests_compressfile";

    inline void putString(IBufferedSerialOutputStream * stream, const char * str)
    {
        stream->put(strlen(str)+1, str);
    }

    void testWrite(const char * title, const IPropertyTree * options)
    {
        CCycleTimer timer;
        Owned<IFile> file(createIFile(testFilename));
        Owned<IBufferedSerialOutputStream> stream;
        Owned<IFileIO> io;
        if (!createTestBufferedOutputStream(stream, io, file, options))
             CPPUNIT_FAIL("Failed to create output stream");

        // Write sample data
        static constexpr const char * field1[30] = {
            "Alpha", "Bravo", "Charlie", "Delta", "Echo", "Foxtrot", "Golf", "Hotel", "India", "Juliet",
            "Kilo", "Lima", "Mike", "November", "Oscar", "Papa", "Quebec", "Romeo", "Sierra", "Tango",
            "Uniform", "Victor", "Whiskey", "X-ray", "Yankee", "Zulu", "Apple", "Banana", "Cherry", "Date"
        };
        static constexpr const char * field2[30] = {
            "Red", "Blue", "Green", "Yellow", "Purple", "Orange", "Black", "White", "Gray", "Pink",
            "Cyan", "Magenta", "Brown", "Violet", "Indigo", "Gold", "Silver", "Bronze", "Copper", "Teal",
            "Maroon", "Olive", "Navy", "Lime", "Coral", "Peach", "Mint", "Lavender", "Plum", "Azure"
        };
        static constexpr const char * field3[30] = {
            "Dog", "Cat", "Mouse", "Horse", "Cow", "Sheep", "Goat", "Pig", "Chicken", "Duck",
            "Goose", "Turkey", "Rabbit", "Deer", "Fox", "Wolf", "Bear", "Lion", "Tiger", "Leopard",
            "Cheetah", "Panther", "Jaguar", "Otter", "Beaver", "Moose", "Elk", "Bison", "Buffalo", "Camel"
        };
        static constexpr const char * field4[30] = {
            "Car", "Bike", "Bus", "Train", "Plane", "Boat", "Truck", "Scooter", "Tram", "Subway",
            "Helicopter", "Jet", "Ship", "Ferry", "Taxi", "Van", "SUV", "Pickup", "Motorcycle", "Skateboard",
            "Rollerblade", "Segway", "Rickshaw", "Cart", "Wagon", "Sled", "Snowmobile", "ATV", "RV", "Yacht"
        };
        static constexpr const char * field5[30] = {
            "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday", "Holiday", "Workday", "Birthday",
            "Anniversary", "Festival", "Meeting", "Conference", "Seminar", "Workshop", "Webinar", "Exam", "Test", "Quiz",
            "Lecture", "Class", "Session", "Break", "Lunch", "Dinner", "Breakfast", "Brunch", "Supper", "Snack"
        };

        unsigned work = options->getPropInt("@work", 0);
        constexpr unsigned numRows = 2000000;
        unsigned counter = 17; // Start with a prime number

        for (unsigned i = 0; i < numRows; ++i)
        {
            unsigned idx1 = (counter * 17) % 30;
            unsigned idx2 = (counter * 19) % 30;
            unsigned idx3 = (counter * 23) % 30;
            unsigned idx4 = (counter * 29) % 30;
            unsigned idx5 = (counter * 31) % 30;

            putString(stream, field1[idx1]);
            putString(stream, field2[idx2]);
            putString(stream, field3[idx3]);
            putString(stream, field4[idx4]);
            putString(stream, field5[idx5]);
            stream->put(4, &counter);

            for (unsigned i = 0; i < work; i++)
                toil += counter;

            counter += 7919; // Increment by a large prime
        }

        stream->flush();
        offset_t sizeWritten = stream->tell();
        stream.clear();
        io->close();

        DBGLOG("Write '%-25s' took %5ums size=%llu->%llu", title, timer.elapsedMs(), sizeWritten, file->size());

    }
    void testRead(const char * title, const IPropertyTree * options)
    {
        CCycleTimer timer;
        Owned<IFile> file(createIFile(testFilename));
        Owned<IBufferedSerialInputStream> stream;
        Owned<IFileIO> io;
        if (!createTestBufferedInputStream(stream, io, file, options))
             CPPUNIT_FAIL("Failed to create input stream");

        unsigned tempSize = options->getPropInt("@tempSize", 1024);
        MemoryAttr tempBuffer(tempSize);
        offset_t totalRead = 0;
        for (;;)
        {
            size32_t sizeRead = stream->read(tempSize, tempBuffer.mem());
            totalRead += sizeRead;
            if (sizeRead != tempSize)
                break;
        }

        io->close();
        stream.clear();

        DBGLOG("Read  '%-25s' took %5ums size=%llu<-%llu", title, timer.elapsedMs(), totalRead, file->size());
    }

    //Use XML for the options.  Json might be cleaner it cannot set attributes
    static constexpr std::initializer_list<std::pair<const char *, const char *>> testCases
    {
        { "null",                   R"!(sizeIoBuffer="1000000" null="1")!" },
        { "null thread",            R"!(sizeIoBuffer="1000000" null="1" threading="1")!" },
        { "simple",                 R"!()!" },
        { "small buffer",           R"!(sizeIoBuffer="256")!" },
        { "large buffer",           R"!(sizeIoBuffer="4000000")!" },
        { "large buffer append",    R"!(sizeIoBuffer="4000000" extend="1")!" },
        { "lz4",                    R"!(sizeIoBuffer="1000000" compression="lz4")!" },
        // Append to the previous file (in the same format) and check that the file read back is twice as long
        { "lz4 append",             R"!(sizeIoBuffer="1000000" compression="lz4" extend="1")!" },
        // Sequential is the mode that can be used for spill files that are only ready sequentially
        { "lz4 seq",                R"!(sizeIoBuffer="1000000" compression="lz4" sequentialAccess="1")!" },
        { "lz4 seq append",         R"!(sizeIoBuffer="1000000" compression="lz4" sequentialAccess="1" extend="1")!" },
        { "lz4hc3",                 R"!(sizeIoBuffer="1000000" compression="lz4hc3")!" },
        { "zstd",                   R"!(sizeIoBuffer="1000000" compression="zstd")!" },
        { "zstd thread",            R"!(sizeIoBuffer="1000000" compression="zstd" threading="1")!" },
        { "zstd small block",       R"!(sizeIoBuffer="1000000" compression="zstd" sizeCompressBlock="32768")!" },
        { "zstd work",              R"!(sizeIoBuffer="1000000" compression="zstd" work="50")!" },
        { "zstd work thread",       R"!(sizeIoBuffer="1000000" compression="zstd" work="50" threading="1")!" },
        { "zstd seq",               R"!(sizeIoBuffer="1000000" compression="zstd" sequentialAccess="1")!" },
        { "zstd work slow",         R"!(sizeIoBuffer="1000000" compression="zstd" work="50" delayNs="200000000")!" },
        // Check the buffer size is being used - this should be much faster than the line above because the delay is per write
        { "zstd work slow/4",       R"!(sizeIoBuffer="4000000" compression="zstd" work="50" delayNs="200000000")!" },
        { "zstd work thread slow",  R"!(sizeIoBuffer="1000000" compression="zstd" work="50" threading="1" delayNs="200000000")!" },
// Where should the following options be implemented:
//    overwrite
//    optional
    };

    void processTest(const char * title, const char * config)
    {
        START_TEST

        StringBuffer xml;
        xml.append("<providerOptions ").append(config).append("/>");
        Owned<IPropertyTree> options = createPTreeFromXMLString(xml.str());
        testWrite(title, options);
        testRead(title, options);

        END_TEST
    }

    void testStreamOptions()
    {
        for (const auto & test : testCases)
            processTest(test.first, test.second);
    }

    void cleanup()
    {
        Owned<IFile> file(createIFile(testFilename));
        file->remove();
    }
};

CPPUNIT_TEST_SUITE_REGISTRATION( JlibStreamTest );
CPPUNIT_TEST_SUITE_NAMED_REGISTRATION( JlibStreamTest, "JlibStreamTest" );


class JlibFileSeekStressTest : public CppUnit::TestFixture
{
public:
    CPPUNIT_TEST_SUITE(JlibFileSeekStressTest);
        CPPUNIT_TEST(testUncompressedSeeks);
        CPPUNIT_TEST(testCompressedSeeks);
        CPPUNIT_TEST(cleanup);
    CPPUNIT_TEST_SUITE_END();

    static constexpr const char * testFilename = "unittests_seekfile";

    void createSemiRandomFile(IFileIO * io, offset_t size)
    {
        // Create semi-random data where byte value is a function of offset
        // Using simple algorithm: byte = (offset * 31 + offset / 256) to appear random but still compress
        constexpr size32_t bufferSize = 0x10000; // 64KB chunks
        byte buffer[bufferSize];

        offset_t offset = 0;
        while (offset < size)
        {
            size32_t thisSize = (size32_t)std::min((offset_t)bufferSize, size - offset);

            // Fill buffer with semi-random data based on offset
            for (size32_t i = 0; i < thisSize; i++)
            {
                offset_t pos = offset + i;
                // Simple algorithm: multiply by prime, add high byte to create pseudo-randomness
                buffer[i] = (byte)((pos * 31 + pos / 256) & 0xFF);
            }

            io->write(offset, thisSize, buffer);
            offset += thisSize;
        }
    }

    // Verify semi-random data at any offset - used to check random reads
    bool verifySemiRandomData(const byte * data, offset_t offset, size32_t size)
    {
        for (size32_t i = 0; i < size; i++)
        {
            offset_t pos = offset + i;
            byte expected = (byte)((pos * 31 + pos / 256) & 0xFF);
            if (data[i] != expected)
                return false;
        }
        return true;
    }
    void createSemiRandomFile(CompressionMethod compression, offset_t size)
    {
        Owned<IFile> file(createIFile(testFilename));
        Owned<IFileIO> io;
        if (compression != COMPRESS_METHOD_NONE)
            io.setown(createCompressedFileWriter(file, false, false, nullptr, compression, 0, -1, IFEnone));
        else
            io.setown(file->open(IFOcreate));
        createSemiRandomFile(io, size);
    }

    void verifyRandomReads(CompressionMethod compression, offset_t size, size32_t verifySize, unsigned numReads)
    {
        Owned<IFile> file(createIFile(testFilename));
        Owned<IFileIO> io;
        if (compression != COMPRESS_METHOD_NONE)
            io.setown(createCompressedFileReader(file, nullptr, useDefaultIoBufferSize, false, IFEnone));
        else
            io.setown(file->open(IFOread));

        // Perform random reads and verify data
        std::mt19937 randomGenerator; // Use the default seeds so that the results are reproducible
        MemoryAttr buffer(verifySize);

        for (unsigned i = 0; i < numReads; i++)
        {
            offset_t offset = randomGenerator() % (size - verifySize);

            size32_t sizeRead = io->read(offset, verifySize, buffer.mem());
            CPPUNIT_ASSERT_EQUAL(verifySize, sizeRead);
            CPPUNIT_ASSERT(verifySemiRandomData(buffer.bytes(), offset, verifySize));
        }
    }
    void testSeeks(CompressionMethod compression, unsigned verifySize, unsigned numReads)
    {
        offset_t size = 0x40000000; // 1GB
        CCycleTimer timer;
        createSemiRandomFile(compression, size);
        unsigned msToCreate = timer.elapsedMs();

        timer.reset();
        verifyRandomReads(compression, size, verifySize, numReads);

        Owned<IFile> file(createIFile(testFilename));
        offset_t compressedSize = file->size();

        DBGLOG("Verified %u random reads of %u bytes in %s file of size %llu(%llu) in %ums (creation %ums)", numReads, verifySize, translateFromCompMethod(compression), size, compressedSize, timer.elapsedMs(), msToCreate);
    }
    void testSeeks(CompressionMethod compression)
    {
        unsigned verifySize = 0x1000; // 4KB
        unsigned numReads = 2000;
        testSeeks(compression, verifySize, numReads);
    }
    void testUncompressedSeeks()
    {
        testSeeks(COMPRESS_METHOD_NONE);
        testSeeks(COMPRESS_METHOD_NONE, 0x400, 1000000);
    }
    void testCompressedSeeks()
    {
        testSeeks(COMPRESS_METHOD_LZ4);
        testSeeks(COMPRESS_METHOD_LZ4HC3);
        testSeeks(COMPRESS_METHOD_ZSTD);
        testSeeks(COMPRESS_METHOD_LZW);
        testSeeks(COMPRESS_METHOD_LZ4, 0x400, 100000); // Test smaller reads and more of them to increase chance of hitting edge cases in the compressed seek logic
    }
    void cleanup()
    {
        Owned<IFile> file(createIFile(testFilename));
        file->remove();
    }
};

CPPUNIT_TEST_SUITE_REGISTRATION( JlibFileSeekStressTest );
CPPUNIT_TEST_SUITE_NAMED_REGISTRATION( JlibFileSeekStressTest, "JlibFileSeekStressTest" );


// Fill a block with deterministic content that achieves a realistic compression ratio (~50%).
// Even bytes are pseudo-random (high entropy), odd bytes are zero (easily compressed).
// This gives compressors enough redundancy to achieve roughly 2:1 compression.
static void fillBlockSemiCompressible(byte * block, size32_t len, offset_t blockOffset)
{
    uint32_t state = static_cast<uint32_t>(blockOffset ^ (blockOffset >> 32)) ^ 0x5A5A5A5A;
    if (state == 0) state = 1;
    for (size32_t i = 0; i < len; i++)
    {
        if (i & 1)
        {
            block[i] = 0;
        }
        else
        {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            block[i] = static_cast<byte>(state);
        }
    }
}

// Read an entire IBufferedSerialInputStream, accumulate CRC32, return elapsed nanoseconds.
static __uint64 readStreamWithCrc(IBufferedSerialInputStream * in, size32_t readSize, unsigned & readCrc, offset_t limit = UnknownOffset)
{
    MemoryAttr bufMem(readSize);
    byte * buf = static_cast<byte *>(bufMem.bufferBase());
    CRC32 crc;
    CCycleTimer timer;
    offset_t totalRead = 0;
    for (;;)
    {
        size32_t toRead = readSize;
        if (limit != UnknownOffset && (limit - totalRead) < readSize)
            toRead = (size32_t)(limit - totalRead);
        if (toRead == 0)
            break;
        size32_t got = in->read(toRead, buf);
        if (got == 0)
            break;
        crc.tally(got, buf);
        totalRead += got;
    }
    __uint64 ns = timer.elapsedNs();
    readCrc = crc.get();
    return ns;
}

// Write a test file using the serial-stream compression pipeline (matching how Thor writes data).
// Returns the CRC32 of the *uncompressed* content so readers can verify decompression integrity.
//
// Pipeline: IFileIO -> createSerialOutputStream -> createBufferedOutputStream
//           -> createCompressingOutputStream -> createBufferedOutputStream (outer, decompressed-block-sized)
//
// The content is semi-compressible (~50% ratio) so the compressed file is roughly
// half the uncompressed size -- targeting a compressed file just over 4 GB on disk.
static unsigned createCompressedTestFile(const char * filename, offset_t uncompressedSize, const char * compression, size32_t ioBufferSize, bool overwrite = false)
{
    Owned<IFile> file = createIFile(filename);
    if (file->exists() && !overwrite)
    {
        DBGLOG("File %s already exists - will not create. size=%" I64F "d", filename, file->size());
        // read to calculate CRC of existing file content using crc streamer
        Owned<IFileIO> io = file->open(IFOread);
        Owned<ISerialInputStream> rawStream = createSerialInputStream(io);
        Owned<IBufferedSerialInputStream> ioBuffer = createBufferedInputStream(rawStream, ioBufferSize);
        Owned<IExpander> expander = getExpander(compression);
        Owned<ISerialInputStream> decompressed = createDecompressingInputStream(ioBuffer, expander);
        Owned<IBufferedSerialInputStream> in = createBufferedInputStream(decompressed, ioBufferSize);
        unsigned crc;
        readStreamWithCrc(in, ioBufferSize, crc, UnknownOffset);
        return crc;
    }
    DBGLOG("Creating %.2f GB test file (compression=%s)...",
        (double)uncompressedSize / 0x40000000, compression);
    Owned<IFileIO> io = file->open(IFOcreate);
    Owned<ISerialOutputStream> rawStream = createSerialOutputStream(io);
    Owned<IBufferedSerialOutputStream> ioBuffer = createBufferedOutputStream(rawStream, ioBufferSize);
    Owned<ICompressor> compressor = getCompressor(compression);
    Owned<ISerialOutputStream> compStream = createCompressingOutputStream(ioBuffer, compressor);
    Owned<ISerialOutputStream> progStream = createProgressStream(compStream, 0, uncompressedSize, "Creating compress file", 1);
    // Outer buffer collects uncompressed rows before handing blocks to the compressor
    Owned<IBufferedSerialOutputStream> out = createBufferedOutputStream(progStream, ioBufferSize);

    constexpr size32_t blockSize = 0x100000;  // 1 MB write blocks
    MemoryAttr blockMem(blockSize);
    byte * block = static_cast<byte *>(blockMem.bufferBase());
    CRC32 fileCrc;
    offset_t offset = 0;
    while (offset < uncompressedSize)
    {
        size32_t toWrite = static_cast<size32_t>(std::min<offset_t>(blockSize, uncompressedSize - offset));
        fillBlockSemiCompressible(block, toWrite, offset);
        fileCrc.tally(toWrite, block);
        out->put(toWrite, block);
        offset += toWrite;
    }
    out->flush();
    out.clear();
    progStream.clear();
    compStream.clear();
    compressor.clear();
    ioBuffer.clear();
    rawStream.clear();

    double ratio = (double)io->size() / uncompressedSize * 100;
    DBGLOG("File created: compressed=%.1f MB  ratio=%.1f%%",
        (double)io->size() / 0x100000, ratio);

    return fileCrc.get();
}

// "Timing" in the suite name ensures the test is excluded from default unittest runs.
//
// Target scenario: reading multi-GB compressed files from Azure Blob storage where
// 4 MB block size and 16-32 reader threads is the optimal configuration.
//
// Command-line options (all optional):
//   --JlibParallelReadAheadTimingTest.filename=<path>     Use an existing file instead of creating one
//   --JlibParallelReadAheadTimingTest.compression=<type>  Compression codec (default: zstd)
//   --JlibParallelReadAheadTimingTest.size=<MB>           Uncompressed size in MB (default: ~8192)
//   --JlibParallelReadAheadTimingTest.mode=[raw,decompressed,both]
class JlibParallelReadAheadTimingTest : public CppUnit::TestFixture
{
public:
    CPPUNIT_TEST_SUITE(JlibParallelReadAheadTimingTest);
        CPPUNIT_TEST(testParallelReadAheadTiming);
    CPPUNIT_TEST_SUITE_END();
public:

    // ~8 GB uncompressed; with ~50% compression ratio the on-disk file is just over 4 GB.
    static constexpr offset_t defaultUncompressedSize = (offset_t)8 * 0x40000000 + 0x180000;
    static constexpr size32_t defaultChunkSize = 0x400000;  // 4 MB -- Azure Blob optimal block size
    static constexpr size32_t compressBlockSize = 0x10000;   // 64K -- compressed block size for test file creation
    static constexpr size32_t readSize = 0x100000;   // 1 MB consumer read size
    static constexpr size32_t overflowMaxSize = 0x400000;  // 4 MB overflow region
    static constexpr const char * defaultFilename = "parallelReadAheadTimingTest.tmp";
    static constexpr const char * defaultCompression = "zstd";

    void testParallelReadAheadTiming()
    {
        try
        {
            installDefaultFileHooks(nullptr);

            Owned<IPropertyTree> config = getComponentConfigSP();

            StringBuffer configuredFilename;
            config->getProp("JlibParallelReadAheadTimingTest/@filename", configuredFilename);

            StringBuffer compressionType;
            config->getProp("JlibParallelReadAheadTimingTest/@compression", compressionType);
            if (!compressionType.length())
                compressionType.set(defaultCompression);

            bool doRaw = true;
            bool doDecompressed = true;
            StringBuffer modeType;
            config->getProp("JlibParallelReadAheadTimingTest/@mode", modeType);
            if (modeType.length())
            {
                doRaw = strieq(modeType.str(), "raw") || strieq(modeType.str(), "both");
                doDecompressed = strieq(modeType.str(), "decompressed") || strieq(modeType.str(), "both");
            }

            offset_t uncompressedSize = defaultUncompressedSize;
            unsigned sizeMB = config->getPropInt("JlibParallelReadAheadTimingTest/@size", 0);
            if (sizeMB)
                uncompressedSize = (offset_t)sizeMB * 0x100000;

            // If the uncompressed size is smaller than the default chunk size, reduce it
            size32_t chunkSize = defaultChunkSize;
            if (uncompressedSize < chunkSize)
                chunkSize = (size32_t)uncompressedSize;

            if (configuredFilename.length())
            {
                filename.set(configuredFilename);
                DBGLOG("Using configured filename: %s  compression=%s", filename.get(), compressionType.str());
            }
            else
                filename.set(defaultFilename);

            bool overwrite = config->getPropBool("JlibParallelReadAheadTimingTest/@overwrite", false);
            unsigned expectedCrc = createCompressedTestFile(filename, uncompressedSize, compressionType, compressBlockSize, overwrite);

            Owned<IExpander> expander = getExpander(compressionType);

            // --- Serial baseline: single-threaded sequential read with decompression ---
            unsigned serialCrc = 0;
            unsigned serialHalfCrc = 0;
            unsigned serialRawCrc = 0;
            unsigned serialHalfRawCrc = 0;
            offset_t halfReadLimit = uncompressedSize / 2;
            __uint64 serialNs = 0;
            __uint64 serialRawNs = 0;

            Owned<IFile> file = createIFile(filename);
            offset_t fileLen = file->size();

            {
                Owned<IFileIO> io = file->open(IFOread);
                Owned<ISerialInputStream> raw = createSerialInputStream(io);
                Owned<ICrcSerialInputStream> rawCrc = createCrcInputStream(raw);
                Owned<IBufferedSerialInputStream> ioStream = createBufferedInputStream(rawCrc, chunkSize);

                if (doRaw)
                {
                    readStreamWithCrc(ioStream, readSize, serialHalfRawCrc, fileLen / 2);
                    ioStream->reset(0, fileLen);
                    serialRawNs = readStreamWithCrc(ioStream, readSize, serialRawCrc);
                    logResult("Serial (Raw)", fileLen, serialRawNs, serialRawNs);
                }

                if (doDecompressed)
                {
                    if (doRaw)
                        ioStream->reset(0, fileLen);

                    Owned<ISerialInputStream> decompressed = createDecompressingInputStream(ioStream, expander);
                    Owned<IBufferedSerialInputStream> in = createBufferedInputStream(decompressed, chunkSize);

                    readStreamWithCrc(in, readSize, serialHalfCrc, halfReadLimit);
                    in->reset(0, fileLen);
                    serialNs = readStreamWithCrc(in, readSize, serialCrc);
                    serialRawCrc = rawCrc->queryCrc();

                    CPPUNIT_ASSERT_EQUAL_MESSAGE("Serial CRC mismatch", expectedCrc, serialCrc);
                    logResult("Serial (Decompress)", uncompressedSize, serialNs, serialNs);
                }
            }

            // --- Test Parallel Reset ---
            {
                Owned<IFile> pFile = createIFile(filename);
                Owned<IFileIO> pIo = pFile->open(IFOread);
                Owned<IBufferedSerialInputStream> pReadAhead = createParallelReadAheadInputStream(pIo, 4, chunkSize, overflowMaxSize);

                if (doRaw)
                {
                    unsigned parallelHalfRawCrc = 0;
                    unsigned parallelRawCrc = 0;

                    readStreamWithCrc(pReadAhead, readSize, parallelHalfRawCrc, fileLen / 2);
                    CPPUNIT_ASSERT_EQUAL_MESSAGE("Parallel Raw Half CRC mismatch", serialHalfRawCrc, parallelHalfRawCrc);

                    pReadAhead->reset(0, fileLen);
                    readStreamWithCrc(pReadAhead, readSize, parallelRawCrc);
                    CPPUNIT_ASSERT_EQUAL_MESSAGE("Parallel Raw CRC mismatch", serialRawCrc, parallelRawCrc);
                }

                if (doDecompressed)
                {
                    if (doRaw)
                        pReadAhead->reset(0, fileLen);
                    unsigned parallelHalfCrc = 0;
                    unsigned parallelCrc = 0;
                    Owned<ISerialInputStream> pDecompressed = createDecompressingInputStream(pReadAhead, expander);
                    Owned<IBufferedSerialInputStream> pIn = createBufferedInputStream(pDecompressed, chunkSize);

                    readStreamWithCrc(pIn, readSize, parallelHalfCrc, halfReadLimit);
                    CPPUNIT_ASSERT_EQUAL_MESSAGE("Parallel Half CRC mismatch", serialHalfCrc, parallelHalfCrc);

                    pIn->reset(0, fileLen);
                    readStreamWithCrc(pIn, readSize, parallelCrc);
                    CPPUNIT_ASSERT_EQUAL_MESSAGE("Parallel CRC mismatch", serialCrc, parallelCrc);
                }
            }

            // --- Sweep: concurrency x chunk size x consumer read size ---
            DBGLOG("--- Sweep: threads x chunkSize x readSize ---");
            DBGLOG("%-24s | %10s | %10s | %10s", "Label", "Time (us)", "Speed (MB/s)", "Speedup");
            DBGLOG("-------------------------+------------+------------+-----------");
            static constexpr unsigned sweepThreads[] = { 4, 8, 16, 32 };
            static constexpr size32_t sweepChunkSizes[] = { 0x100000, 0x400000 };   // 1M, 4M
            static constexpr size32_t sweepReadSizes[] = { 0x10000, 0x100000, 0x400000 };    //  64K, 1M, 4M

            for (size32_t testChunkSize : sweepChunkSizes)
            {
                for (unsigned numThreads : sweepThreads)
                {
                    for (size32_t testReadSize : sweepReadSizes)
                    {
                        {
                            size32_t currentOverflowMaxSize = std::min<size32_t>(overflowMaxSize, (numThreads - 1) * testChunkSize);
                            Owned<IFile> file = createIFile(filename);
                            Owned<IFileIO> io = file->open(IFOread);
                            Owned<IBufferedSerialInputStream> readAhead = createParallelReadAheadInputStream(io, numThreads, testChunkSize, currentOverflowMaxSize);

                            if (doRaw)
                            {
                                // Measure pure read-ahead performance first
                                unsigned parallelRawCrcIter = 0;
                                __uint64 parallelRawNsIter = readStreamWithCrc(readAhead, testReadSize, parallelRawCrcIter);
                                CPPUNIT_ASSERT_EQUAL_MESSAGE("Sweep parallel raw data CRC mismatch", serialRawCrc, parallelRawCrcIter);

                                VStringBuffer labelRaw("t=%u c=%uK r=%uK (Raw)", numThreads, testChunkSize / 1024, testReadSize / 1024);
                                logResult(labelRaw.str(), fileLen, parallelRawNsIter, serialRawNs);
                            }

                            if (doDecompressed)
                            {
                                if (doRaw)
                                    readAhead->reset(0, fileLen);
                                Owned<ISerialInputStream> decompressed = createDecompressingInputStream(readAhead, expander);
                                Owned<IBufferedSerialInputStream> in = createBufferedInputStream(decompressed, testReadSize);

                                unsigned parallelCrc = 0;
                                __uint64 parallelNs = readStreamWithCrc(in, testReadSize, parallelCrc);
                                CPPUNIT_ASSERT(in->eos());

                                VStringBuffer crcMsg("Sweep t=%u chunk=%uK read=%uK CRC mismatch",
                                                    numThreads, testChunkSize / 1024, testReadSize / 1024);
                                CPPUNIT_ASSERT_EQUAL_MESSAGE(crcMsg.str(), serialCrc, parallelCrc);

                                VStringBuffer label("t=%u c=%uK r=%uK (Decompress)", numThreads, testChunkSize / 1024, testReadSize / 1024);
                                logResult(label.str(), uncompressedSize, parallelNs, serialNs);
                            }
                        }
                    }
                }
            }
        }
        catch (IException *e)
        {
            StringBuffer msg("Unexpected exception in testParallelReadAheadTiming: ");
            e->errorMessage(msg);
            EXCLOG(e);
            e->Release();
            CPPUNIT_FAIL(msg.str());
        }
    }

private:
    void logResult(const char * label, offset_t dataSize, __uint64 elapsedNs, __uint64 serialNs)
    {
        double mbs = (double)dataSize / elapsedNs * 1000;
        double speedup = (double)serialNs / elapsedNs;
        DBGLOG("%-24s | %10llu | %10.1f | %9.2fx", label, elapsedNs / 1000, mbs, speedup);
    }

    StringAttr filename;
};

CPPUNIT_TEST_SUITE_REGISTRATION(JlibParallelReadAheadTimingTest);
CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(JlibParallelReadAheadTimingTest, "JlibParallelReadAheadTimingTest");

//===========================================================================
// RowStreamTest
// Tests createRowStream() for both uncompressed files and
// the compressed parallel read-ahead path (CCompressedBlockExpandingStream).
//
// Uses prefetchRow() throughout to avoid the roxiemem allocator dependency.
// sz from prefetchRow() is 0 without a translator — correct, expected behaviour.
//
// The row type, meta/serializer/deserializer/prefetcher stubs, and row
// read/write/assert helpers below are only used by this fixture, so they are
// nested inside it rather than exposed at file scope.
//===========================================================================

class RowStreamTest : public CppUnit::TestFixture
{
    CPPUNIT_TEST_SUITE(RowStreamTest);
        CPPUNIT_TEST(testUncompressed);
        CPPUNIT_TEST(testCompressedLZ4);
        CPPUNIT_TEST(testCompressedViaFileIO);
        CPPUNIT_TEST(testParallelReadAheadResetAfterEOF);
        CPPUNIT_TEST(testParallelReadAheadPeekBuffers);
        CPPUNIT_TEST(testParallelReadAheadExactChunkMultiple);
        CPPUNIT_TEST(testOffset);
        CPPUNIT_TEST(testEdgeCases);
        CPPUNIT_TEST(cleanup);
    CPPUNIT_TEST_SUITE_END();

    static constexpr unsigned numRows = 200000; // 6.4 MB uncompressed, reliably spans multiple 1MB compressed blocks

    struct ReadAheadConfig
    {
        unsigned numThreads; // 0 = leave unset (plane-based default)
        size32_t chunkSize;  // 0 = leave unset (plane-based default)
    };

    static constexpr ReadAheadConfig fullReadAheadConfigs[] =
    {
        { 0, 0 },          // unset - plane-based default (no plane on these temp files, so single-threaded)
        { 4, 0 },          // explicit thread count, default chunk size (default readhead blocksize < compressed blocksize => single threaded)
        { 4, 0x40000 },    // explicit thread count + small chunk size, to force genuinely chunked parallel reads on this small test file
        { 32, 0x2000 },    // higher thread count + very small chunk size, to stress many chunks/threads
    };

    // Used where the parallel read-ahead matrix has already been exercised elsewhere (e.g. offset/edge-case
    // correctness): just check the plane-based default and one genuinely-parallel configuration.
    static constexpr ReadAheadConfig quickReadAheadConfigs[] =
    {
        { 0, 0 },
        { 32, 0x2000 },
    };

#pragma pack(push, 1)
    struct TestRow
    {
        uint32_t index;
        uint32_t crc;
        byte     data[24];
    };
#pragma pack(pop)
    static_assert(sizeof(TestRow) == 32, "TestRow size mismatch");

    static TestRow makeTestRow(unsigned i)
    {
        TestRow row;
        row.index = i;
        row.crc = crc32((const char *)&i, sizeof(i), 0);
        for (unsigned j = 0; j < sizeof(row.data); j++)
            row.data[j] = (byte)(i * 7u + j * 13u);
        return row;
    }

    static void assertTestRow(const TestRow & row, unsigned expectedIndex)
    {
        CPPUNIT_ASSERT_EQUAL(expectedIndex, row.index);
        unsigned expectedCrc = crc32((const char *)&expectedIndex, sizeof(expectedIndex), 0);
        CPPUNIT_ASSERT_EQUAL(expectedCrc, row.crc);
        for (unsigned j = 0; j < sizeof(row.data); j++)
        {
            byte expected = (byte)(expectedIndex * 7u + j * 13u);
            if (expected != row.data[j])
            {
                CPPUNIT_FAIL(VStringBuffer("Row %u data[%u]: expected %u got %u",
                    expectedIndex, j, expected, row.data[j]).str());
            }
        }
    }

    // Advances readOffset by fixedSize inside a CThorContiguousRowBuffer.
    class CTestFixedRowPrefetcher final : public CInterfaceOf<ISourceRowPrefetcher>
    {
        size32_t fixedSize;
    public:
        explicit CTestFixedRowPrefetcher(size32_t _fixedSize) : fixedSize(_fixedSize) {}
        virtual void readAhead(IRowPrefetcherSource & in) override { in.skip(fixedSize); }
    };

    class CTestFixedRowSerializer final : public CInterfaceOf<IOutputRowSerializer>
    {
        size32_t fixedSize;
    public:
        explicit CTestFixedRowSerializer(size32_t _fixedSize) : fixedSize(_fixedSize) {}
        virtual void serialize(IRowSerializerTarget & out, const byte * self) override
        { out.put(fixedSize, self); }
    };

    class CTestFixedRowDeserializer final : public CInterfaceOf<IOutputRowDeserializer>
    {
        size32_t fixedSize;
    public:
        explicit CTestFixedRowDeserializer(size32_t _fixedSize) : fixedSize(_fixedSize) {}
        virtual size32_t deserialize(ARowBuilder & rowBuilder, IRowDeserializerSource & in) override
        {
            byte * target = rowBuilder.ensureCapacity(fixedSize, nullptr);
            in.read(fixedSize, target);
            return fixedSize;
        }
    };

    class CTestFixedRowMeta final : public CInterfaceOf<IOutputMetaData>
    {
        size32_t fixedSize;
    public:
        explicit CTestFixedRowMeta(size32_t _fixedSize) : fixedSize(_fixedSize) {}

        virtual size32_t getRecordSize(const void *) override        { return fixedSize; }
        virtual size32_t getMinRecordSize() const override           { return fixedSize; }
        virtual size32_t getFixedSize() const override               { return fixedSize; }
        virtual void toXML(const byte *, IXmlWriter &) override      {}
        virtual unsigned getVersion() const override                 { return OUTPUTMETADATA_VERSION; }
        virtual unsigned getMetaFlags() override                     { return 0; }
        virtual const RtlTypeInfo * queryTypeInfo() const override   { return nullptr; }
        virtual void destruct(byte *) override                       {}
        virtual IOutputRowSerializer * createDiskSerializer(ICodeContext *, unsigned) override
        { return new CTestFixedRowSerializer(fixedSize); }
        virtual IOutputRowDeserializer * createDiskDeserializer(ICodeContext *, unsigned) override
        { return new CTestFixedRowDeserializer(fixedSize); }
        // Must be non-null: CRowStreamReader only connects the prefetch buffer when this returns non-null.
        virtual ISourceRowPrefetcher * createDiskPrefetcher() override
        { return new CTestFixedRowPrefetcher(fixedSize); }
        virtual IOutputMetaData * querySerializedDiskMeta() override  { return this; }
        virtual IOutputRowSerializer * createInternalSerializer(ICodeContext *, unsigned) override
        { return new CTestFixedRowSerializer(fixedSize); }
        virtual IOutputRowDeserializer * createInternalDeserializer(ICodeContext *, unsigned) override
        { return new CTestFixedRowDeserializer(fixedSize); }
        virtual void process(const byte *, IFieldProcessor &, unsigned, unsigned) override {}
        virtual void walkIndirectMembers(const byte *, IIndirectMemberVisitor &) override  {}
        virtual IOutputMetaData * queryChildMeta(unsigned) override   { return nullptr; }
        virtual const RtlRecord & queryRecordAccessor(bool) const override { throwUnexpected(); }
    };

    // Uses Linked<> for meta: caller retains its own Owned<> reference.
    class CTestRowInterfaces final : public CInterfaceOf<IRowInterfaces>
    {
        Linked<IOutputMetaData>        meta;
        Owned<IOutputRowSerializer>    serializer;
        Owned<IOutputRowDeserializer>  deserializer;
    public:
        explicit CTestRowInterfaces(IOutputMetaData * _meta) : meta(_meta)
        {
            serializer.setown(meta->createDiskSerializer(nullptr, 0));
            deserializer.setown(meta->createDiskDeserializer(nullptr, 0));
        }
        virtual IEngineRowAllocator * queryRowAllocator() override  { return nullptr; }
        virtual IOutputRowSerializer * queryRowSerializer() override { return serializer; }
        virtual IOutputRowDeserializer * queryRowDeserializer() override { return deserializer; }
        virtual IOutputMetaData * queryRowMetaData() override       { return meta; }
        virtual unsigned queryActivityId() const override           { return 0; }
        virtual ICodeContext * queryCodeContext() override           { return nullptr; }
    };

    static void writeTestRows(IFileIO * io, unsigned numRows)
    {
        offset_t pos = 0;
        for (unsigned i = 0; i < numRows; i++)
        {
            TestRow row = makeTestRow(i);
            size32_t written = io->write(pos, sizeof(row), &row);
            CPPUNIT_ASSERT_EQUAL((size32_t)sizeof(row), written);
            pos += sizeof(row);
        }
    }

    static void assertRows(IExtRowStream * stream, unsigned numRows)
    {
        for (unsigned i = 0; i < numRows; i++)
        {
            size32_t sz = 0;
            const TestRow * row = (const TestRow *)stream->prefetchRow(sz);
            if (!row)
            {
                CPPUNIT_FAIL(VStringBuffer("Unexpected EOF at row %u (expected %u rows)", i, numRows).str());
                return;
            }
            assertTestRow(*row, i);
            stream->prefetchDone();
        }
        size32_t sz = 0;
        CPPUNIT_ASSERT_MESSAGE("Expected EOF after last row", stream->prefetchRow(sz) == nullptr);
        stream->stop();
    }

    static void assertRowsFrom(IExtRowStream * stream, unsigned firstRow, unsigned count)
    {
        for (unsigned i = 0; i < count; i++)
        {
            size32_t sz = 0;
            const TestRow * row = (const TestRow *)stream->prefetchRow(sz);
            if (!row)
            {
                CPPUNIT_FAIL(VStringBuffer("Unexpected EOF at row %u of %u (firstRow=%u)", i, count, firstRow).str());
                return;
            }
            assertTestRow(*row, firstRow + i);
            stream->prefetchDone();
        }
    }

    static void assertRawStreamRows(IBufferedSerialInputStream * stream, unsigned numRows)
    {
        for (unsigned i = 0; i < numRows; i++)
        {
            TestRow row;
            size32_t got = stream->read(sizeof(row), &row);
            CPPUNIT_ASSERT_EQUAL((size32_t)sizeof(row), got);
            assertTestRow(row, i);
        }

        TestRow row;
        CPPUNIT_ASSERT_EQUAL((size32_t)0, stream->read(sizeof(row), &row));
    }

    static void assertStreamBytes(const byte * actual, offset_t offset, size32_t len)
    {
        for (size32_t i = 0; i < len; i++)
        {
            offset_t byteOffset = offset + i;
            TestRow row = makeTestRow(byteOffset / sizeof(TestRow));
            const byte * expected = reinterpret_cast<const byte *>(&row);
            CPPUNIT_ASSERT_EQUAL(expected[byteOffset % sizeof(TestRow)], actual[i]);
        }
    }

public:
    Owned<IOutputMetaData> meta;
    Owned<IRowInterfaces>  rowIf;

    virtual void setUp() override
    {
        meta.setown(new CTestFixedRowMeta(sizeof(TestRow)));
        rowIf.setown(new CTestRowInterfaces(meta));
    }

    virtual void tearDown() override
    {
        rowIf.clear();
        meta.clear();
    }

    void runUncompressedTest(const char * filename, const ReadAheadConfig & config)
    {
        Owned<IFile>         file   = createIFile(filename);
        FileRowStreamOptions options;
        if (config.numThreads)
            options.numThreads = config.numThreads;
        if (config.chunkSize)
            options.chunkSize = config.chunkSize;
        Owned<IExtRowStream> stream = createRowStream(file, rowIf, options);
        CPPUNIT_ASSERT_MESSAGE("createRowStream returned null (uncompressed)", stream != nullptr);
        assertRows(stream, numRows);
    }

    void testUncompressed()
    {
        const char * filename = "rowstream_test_uncompressed.tmp";
        {
            Owned<IFile>   file = createIFile(filename);
            Owned<IFileIO> io   = file->open(IFOcreate);
            writeTestRows(io, numRows);
        }
        for (const ReadAheadConfig & config : fullReadAheadConfigs)
            runUncompressedTest(filename, config);
    }

    void runCompressedTest(const char * filename, const ReadAheadConfig & config)
    {
        Owned<IFile>         file   = createIFile(filename);
        FileRowStreamOptions options;
        options.rwFlags = DEFAULT_RWFLAGS | rw_compress;
        if (config.numThreads)
            options.numThreads = config.numThreads;
        if (config.chunkSize)
            options.chunkSize = config.chunkSize;
        Owned<IExtRowStream> stream = createRowStream(file, rowIf, options);
        CPPUNIT_ASSERT_MESSAGE("createRowStream returned null (compressed)", stream != nullptr);
        assertRows(stream, numRows);
    }

    void createCompressedTestFile(const char * filename, CompressionMethod compMethod, unsigned rowsToWrite = numRows)
    {
        Owned<IFile>   file = createIFile(filename);
        Owned<IFileIO> io   = createCompressedFileWriter(file, false, false, nullptr,
                                   compMethod, 0, useDefaultIoBufferSize, IFEnone);
        CPPUNIT_ASSERT_MESSAGE("createCompressedFileWriter failed", io != nullptr);
        writeTestRows(io, rowsToWrite);
        io->close();
    }

    // Exercises the full numThreads/chunkSize matrix via LZ4. The parallel read-ahead logic operates on the
    // decompressed byte stream and is codec-agnostic, and codec-specific decompression correctness is already
    // covered by JlibFileTest/JlibFileStressTest, so no other codecs are tested here.
    void testCompressedLZ4()
    {
        const char * filename = "rowstream_test_lz4.tmp";
        createCompressedTestFile(filename, COMPRESS_METHOD_LZ4);
        for (const ReadAheadConfig & config : fullReadAheadConfigs)
            runCompressedTest(filename, config);
    }

    // Verifies that createRowStream(IFileIO*) works correctly when given a compressed IFileIO,
    // testing the overload that accepts a pre-opened file IO rather than an IFile. This overload
    // also honours numThreads/chunkSize (via a dynamic_cast to ICompressedFileIO), so it's swept
    // the same way as the IFile* overload.
    void testCompressedViaFileIO()
    {
        const char * filename = "rowstream_test_fileio.tmp";
        {
            Owned<IFile>   file = createIFile(filename);
            Owned<IFileIO> io   = createCompressedFileWriter(file, false, false, nullptr,
                                       COMPRESS_METHOD_LZ4, 0, useDefaultIoBufferSize, IFEnone);
            writeTestRows(io, numRows);
            io->close();
        }
        for (const ReadAheadConfig & config : quickReadAheadConfigs)
        {
            Owned<IFile>   file   = createIFile(filename);
            Owned<IFileIO> fileio = createCompressedFileReader(file, nullptr, useDefaultIoBufferSize, false, IFEnone);
            CPPUNIT_ASSERT_MESSAGE("createCompressedFileReader failed", fileio != nullptr);

            RowStreamOptions options;
            if (config.numThreads)
                options.numThreads = config.numThreads;
            if (config.chunkSize)
                options.chunkSize = config.chunkSize;
            Owned<IExtRowStream> stream = createRowStream(fileio, rowIf, options);
            CPPUNIT_ASSERT_MESSAGE("createRowStream(IFileIO) returned null", stream != nullptr);
            assertRows(stream, numRows);
        }
    }

    void testParallelReadAheadResetAfterEOF()
    {
        static constexpr const char * filename = "rowstream_test_lz4.tmp";
        static constexpr unsigned numThreads = 32;
        static constexpr size32_t chunkSize = 0x2000;

        Owned<IFile> file = createIFile(filename);
        if (!file->exists())
            createCompressedTestFile(filename, COMPRESS_METHOD_LZ4);

        Owned<IFileIO> io = createCompressedFileReader(file, nullptr, useDefaultIoBufferSize, false, IFEnone);
        offset_t fileSize = io->size();
        Owned<IBufferedSerialInputStream> stream = createParallelReadAheadInputStream(io, numThreads, chunkSize, ParallelReadAheadArbitraryPeek, 0, fileSize);
        CPPUNIT_ASSERT_EQUAL((unsigned __int64)numThreads, stream->getStatistic(StNumParallelReadAheadThreads));

        assertRawStreamRows(stream, numRows);
        stream->reset(0, fileSize);
        assertRawStreamRows(stream, numRows);
    }

    void testParallelReadAheadPeekBuffers()
    {
        static constexpr const char * filename = "rowstream_test_lz4.tmp";
        static constexpr unsigned numThreads = 4;
        static constexpr size32_t chunkSize = 0x200;

        Owned<IFile> file = createIFile(filename);
        if (!file->exists())
            createCompressedTestFile(filename, COMPRESS_METHOD_LZ4);

        Owned<IFileIO> io = createCompressedFileReader(file, nullptr, useDefaultIoBufferSize, false, IFEnone);
        offset_t fileSize = io->size();
        Owned<IBufferedSerialInputStream> stream = createParallelReadAheadInputStream(io, numThreads, chunkSize, ParallelReadAheadArbitraryPeek, 0, fileSize);
        CPPUNIT_ASSERT_EQUAL((unsigned __int64)chunkSize, stream->getStatistic(StSizeParallelReadAheadChunk));

        size32_t got = 0;
        const byte * data = static_cast<const byte *>(stream->peek(chunkSize / 2, got));
        CPPUNIT_ASSERT(data != nullptr);
        CPPUNIT_ASSERT(got >= chunkSize / 2);
        assertStreamBytes(data, 0, chunkSize / 2);

        stream->skip(chunkSize / 2);
        offset_t pos = chunkSize / 2;
        offset_t wrapPos = (numThreads - 1) * chunkSize + 17;
        stream->skip(wrapPos - pos);
        pos = wrapPos;

        data = static_cast<const byte *>(stream->peek(chunkSize, got));
        CPPUNIT_ASSERT(data != nullptr);
        CPPUNIT_ASSERT(got >= chunkSize);
        assertStreamBytes(data, pos, chunkSize);

        size32_t oversizedPeek = chunkSize + 73;
        data = static_cast<const byte *>(stream->peek(oversizedPeek, got));
        CPPUNIT_ASSERT(data != nullptr);
        CPPUNIT_ASSERT(got >= oversizedPeek);
        assertStreamBytes(data, pos, oversizedPeek);

        data = static_cast<const byte *>(stream->peek(64, got));
        CPPUNIT_ASSERT(data != nullptr);
        CPPUNIT_ASSERT(got >= 64);
        assertStreamBytes(data, pos, 64);

        stream->skip(100);
        pos += 100;
        data = static_cast<const byte *>(stream->peek(80, got));
        CPPUNIT_ASSERT(data != nullptr);
        CPPUNIT_ASSERT(got >= 80);
        assertStreamBytes(data, pos, 80);
    }

    // An input whose length is an exact multiple of the chunk size never produces a short read,
    // which is the only way the consumer recognises the end of the stream.  Reading one to
    // completion checks that the final empty chunk is still published.
    void testParallelReadAheadExactChunkMultiple()
    {
        static constexpr const char * filename = "rowstream_test_uncompressed.tmp";
        static constexpr size32_t chunkSize = 0x2000;
        static constexpr unsigned numThreads = 8;

        Owned<IFile> file = createIFile(filename);
        if (!file->exists())
        {
            Owned<IFileIO> out = file->open(IFOcreate);
            writeTestRows(out, numRows);
        }
        Owned<IFileIO> io = file->open(IFOread);
        offset_t alignedSize = (io->size() / chunkSize) * chunkSize;
        CPPUNIT_ASSERT(alignedSize > (offset_t)numThreads * chunkSize); // must span more than one lap of the ring

        Owned<IBufferedSerialInputStream> stream = createParallelReadAheadInputStream(io, numThreads, chunkSize, ParallelReadAheadArbitraryPeek, 0, alignedSize);

        MemoryAttr buf(chunkSize);
        byte * data = static_cast<byte *>(buf.mem());
        offset_t pos = 0;
        while (pos < alignedSize)
        {
            size32_t want = chunkSize;
            if (want > alignedSize - pos)
                want = (size32_t)(alignedSize - pos);
            CPPUNIT_ASSERT_EQUAL(want, stream->read(want, data));
            assertStreamBytes(data, pos, want);
            pos += want;
        }
        byte b;
        CPPUNIT_ASSERT_EQUAL((size32_t)0, stream->read(1, &b));
    }

    void runOffsetUncompressedTest(unsigned firstRow, unsigned numOffsetRows, offset_t byteOffset, offset_t byteLen, const ReadAheadConfig & config)
    {
        const char * f = "rowstream_test_offset_unc.tmp";
        Owned<IFile>         file   = createIFile(f);
        FileRowStreamOptions options;
        options.offset = byteOffset;
        options.len = byteLen;
        options.maxRows = numOffsetRows;
        if (config.numThreads)
            options.numThreads = config.numThreads;
        if (config.chunkSize)
            options.chunkSize = config.chunkSize;
        Owned<IExtRowStream> stream = createRowStream(file, rowIf, options);
        CPPUNIT_ASSERT_MESSAGE("createRowStream returned null (uncompressed, offset)", stream != nullptr);
        assertRowsFrom(stream, firstRow, numOffsetRows);
        // len is enforced by createFileSerialStream, so the stream must be at EOF
        size32_t sz = 0;
        CPPUNIT_ASSERT_MESSAGE("Expected EOF after len-limited uncompressed read", stream->prefetchRow(sz) == nullptr);
        stream->stop();
    }

    void runOffsetCompressedTest(unsigned firstRow, unsigned numOffsetRows, offset_t byteOffset, offset_t byteLen, const ReadAheadConfig & config)
    {
        const char * f = "rowstream_test_offset_lz4.tmp";
        Owned<IFile>         file   = createIFile(f);
        FileRowStreamOptions options;
        options.offset = byteOffset;
        options.len = byteLen;
        options.maxRows = numOffsetRows;
        options.rwFlags = DEFAULT_RWFLAGS | rw_compress;
        if (config.numThreads)
            options.numThreads = config.numThreads;
        if (config.chunkSize)
            options.chunkSize = config.chunkSize;
        Owned<IExtRowStream> stream = createRowStream(file, rowIf, options);
        CPPUNIT_ASSERT_MESSAGE("createRowStream returned null (compressed, offset)", stream != nullptr);
        assertRowsFrom(stream, firstRow, numOffsetRows);
        // len is now enforced by CCompressedBlockExpandingStream; stream must be at EOF
        size32_t sz2 = 0;
        CPPUNIT_ASSERT_MESSAGE("Expected EOF after len-limited compressed read", stream->prefetchRow(sz2) == nullptr);
        stream->stop();
    }

    void testOffset()
    {
        static constexpr unsigned firstRow = 1000;
        static constexpr unsigned numOffsetRows = 200;
        static constexpr offset_t byteOffset = (offset_t)firstRow * sizeof(TestRow);
        static constexpr offset_t byteLen    = (offset_t)numOffsetRows * sizeof(TestRow);

        {
            Owned<IFile>   file = createIFile("rowstream_test_offset_unc.tmp");
            Owned<IFileIO> io   = file->open(IFOcreate);
            writeTestRows(io, numRows);
        }
        for (const ReadAheadConfig & config : quickReadAheadConfigs)
            runOffsetUncompressedTest(firstRow, numOffsetRows, byteOffset, byteLen, config);

        createCompressedTestFile("rowstream_test_offset_lz4.tmp", COMPRESS_METHOD_LZ4);
        for (const ReadAheadConfig & config : quickReadAheadConfigs)
            runOffsetCompressedTest(firstRow, numOffsetRows, byteOffset, byteLen, config);
    }

    void runEdgeEmptyTest(const ReadAheadConfig & config)
    {
        const char * f = "rowstream_edge_empty.tmp";
        Owned<IFile>         file   = createIFile(f);
        FileRowStreamOptions options;
        if (config.numThreads)
            options.numThreads = config.numThreads;
        if (config.chunkSize)
            options.chunkSize = config.chunkSize;
        Owned<IExtRowStream> stream = createRowStream(file, rowIf, options);
        CPPUNIT_ASSERT_MESSAGE("createRowStream returned null (empty file)", stream != nullptr);
        assertRows(stream, 0);
    }

    void runEdgeOneUncompressedTest(const ReadAheadConfig & config)
    {
        const char * f = "rowstream_edge_one_unc.tmp";
        Owned<IFile>         file   = createIFile(f);
        FileRowStreamOptions options;
        if (config.numThreads)
            options.numThreads = config.numThreads;
        if (config.chunkSize)
            options.chunkSize = config.chunkSize;
        Owned<IExtRowStream> stream = createRowStream(file, rowIf, options);
        assertRows(stream, 1);
    }

    void runEdgeOneLZ4Test(const ReadAheadConfig & config)
    {
        const char * f = "rowstream_edge_one_lz4.tmp";
        Owned<IFile>         file   = createIFile(f);
        FileRowStreamOptions options;
        options.rwFlags = DEFAULT_RWFLAGS | rw_compress;
        if (config.numThreads)
            options.numThreads = config.numThreads;
        if (config.chunkSize)
            options.chunkSize = config.chunkSize;
        Owned<IExtRowStream> stream = createRowStream(file, rowIf, options);
        assertRows(stream, 1);
    }

    void runEdgeOneBlockTest(unsigned blockRows, const ReadAheadConfig & config)
    {
        const char * f = "rowstream_edge_oneblock.tmp";
        Owned<IFile>         file   = createIFile(f);
        FileRowStreamOptions options;
        options.rwFlags = DEFAULT_RWFLAGS | rw_compress;
        if (config.numThreads)
            options.numThreads = config.numThreads;
        if (config.chunkSize)
            options.chunkSize = config.chunkSize;
        Owned<IExtRowStream> stream = createRowStream(file, rowIf, options);
        assertRows(stream, blockRows);
    }

    void testEdgeCases()
    {
        { Owned<IFile> file = createIFile("rowstream_edge_empty.tmp"); file->open(IFOcreate); }
        for (const ReadAheadConfig & config : quickReadAheadConfigs)
            runEdgeEmptyTest(config);

        {
            Owned<IFile>   file = createIFile("rowstream_edge_one_unc.tmp");
            Owned<IFileIO> io   = file->open(IFOcreate);
            writeTestRows(io, 1);
        }
        for (const ReadAheadConfig & config : quickReadAheadConfigs)
            runEdgeOneUncompressedTest(config);

        createCompressedTestFile("rowstream_edge_one_lz4.tmp", COMPRESS_METHOD_LZ4, 1);
        for (const ReadAheadConfig & config : quickReadAheadConfigs)
            runEdgeOneLZ4Test(config);

        const unsigned blockRows = 0x100000 / sizeof(TestRow);
        createCompressedTestFile("rowstream_edge_oneblock.tmp", COMPRESS_METHOD_LZ4, blockRows);
        for (const ReadAheadConfig & config : quickReadAheadConfigs)
            runEdgeOneBlockTest(blockRows, config);
    }

    void cleanup()
    {
        static const char * const files[] = {
            "rowstream_test_uncompressed.tmp", "rowstream_test_lz4.tmp",
            "rowstream_test_fileio.tmp",
            "rowstream_test_offset_unc.tmp",   "rowstream_test_offset_lz4.tmp",
            "rowstream_edge_empty.tmp",        "rowstream_edge_one_unc.tmp",
            "rowstream_edge_one_lz4.tmp",      "rowstream_edge_oneblock.tmp",
        };
        for (const char * f : files)
        {
            Owned<IFile> file = createIFile(f);
            if (file->exists())
                file->remove();
        }
    }
};

CPPUNIT_TEST_SUITE_REGISTRATION(RowStreamTest);
CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(RowStreamTest, "RowStreamTest");

#endif
