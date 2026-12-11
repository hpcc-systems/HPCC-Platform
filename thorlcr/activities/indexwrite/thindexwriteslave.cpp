/*##############################################################################

    HPCC SYSTEMS software Copyright (C) 2012 HPCC Systems®.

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

#include "jio.hpp"
#include "jfile.hpp"
#include "jplane.hpp"
#include "jtime.hpp"
#include "jfile.ipp"

#include "thbuf.hpp"
#include "slave.ipp"
#include "thexception.hpp"
#include "thmfilemanager.hpp"
#include "thactivityutil.ipp"
#include "keybuild.hpp"
#include "thbufdef.hpp"
#include "backup.hpp"
#include "thorfile.hpp"

#define SINGLEPART_KEY_TRANSFER_SIZE 0x10000
#define FEWWARNCAP 10


class IndexWriteSlaveActivity : public ProcessSlaveActivity, public ILookAheadStopNotify, implements ICopyFileProgress, implements IBlobCreator
{
    typedef ProcessSlaveActivity PARENT;
    StringAttr logicalFilename;
    Owned<IPartDescriptor> partDesc, tlkDesc;
    IHThorIndexWriteArg *helper;
    Owned<IKeyBuilder> builder;
    mutable CriticalSection builderCS{SYNC_LOCATION};
    Owned<IRowStream> myInputStream;
    Owned<IPropertyTree> metadata;
    Linked<IEngineRowAllocator> outRowAllocator;

    bool buildTlk, active;
    bool sizeSignalled;
    bool isLocal, singlePartKey, reportOverflow, fewcapwarned, refactor;
    bool defaultNoSeek = false;
    unsigned __int64 totalCount;

    size32_t lastRowSize, firstRowSize, maxRecordSizeSeen, keyedSize;
    offset_t uncompressedSize = 0;
    offset_t originalBlobSize = 0;
    offset_t partDiskSize = UINT_MAX; // unset
    offset_t tlkDiskSize = UINT_MAX; // unset

    MemoryBuffer rowBuff;
    OwnedConstThorRow lastRow, firstRow;
    StringBuffer indexCompressionType;
    bool needFirstRow, enableTlkPart0, receivingTag2;

    unsigned replicateDone;
    Owned<IFile> existingTlkIFile;
    unsigned partCrc, tlkCrc;
    mptag_t mpTag2;
    Owned<IRowServer> rowServer;
    bool needsSeek = true;

    void init()
    {
        sizeSignalled = false;
        totalCount = 0;
        lastRowSize = firstRowSize = 0;
        keyedSize = 0;
        replicateDone = 0;
        fewcapwarned = false;
        needFirstRow = true;
        receivingTag2 = false;
        uncompressedSize = 0;
        originalBlobSize = 0;
        partDiskSize = UINT_MAX; // unset
        tlkDiskSize = UINT_MAX; // unset
    }
public:
    IMPLEMENT_IINTERFACE_USING(PARENT);

    IndexWriteSlaveActivity(CGraphElementBase *_container) : ProcessSlaveActivity(_container, indexWriteActivityStatistics)
    {
        helper = static_cast <IHThorIndexWriteArg *> (queryHelper());
        init();
        maxRecordSizeSeen = 0;
        active = false;
        isLocal = false;
        buildTlk = true;
        singlePartKey = false;
        refactor = false;
        enableTlkPart0 = (0 != container.queryJob().getWorkUnitValueInt("enableTlkPart0", globals->getPropBool("@enableTlkPart0", true)));
        defaultNoSeek = (0 != container.queryJob().getWorkUnitValueInt("noSeekBuildIndex", globals->getPropBool("@noSeekBuildIndex", isContainerized())));
        reInit = (0 != (TIWvarfilename & helper->getFlags()));
        StringBuffer defaultIndexCompression;
        container.queryJob().getWorkUnitValue("defaultIndexCompression", defaultIndexCompression);
        getIndexCompressionType(indexCompressionType, helper, defaultIndexCompression.str());
    }
    virtual void init(MemoryBuffer &data, MemoryBuffer &slaveData) override
    {
        isLocal = 0 != (TIWlocal & helper->getFlags());

        mpTag = container.queryJobChannel().deserializeMPTag(data);
        mpTag2 = container.queryJobChannel().deserializeMPTag(data);
        data.read(active);
        if (active)
        {
            data.read(logicalFilename);
            partDesc.setown(deserializePartFileDescriptor(data));
        }

        data.read(singlePartKey);
        data.read(refactor);
        if (singlePartKey)
            buildTlk = false;
        else
        {
            data.read(buildTlk);
            if (firstNode())
            {
                if (buildTlk)
                    tlkDesc.setown(deserializePartFileDescriptor(data));
                else if (!isLocal) // existing tlk then..
                {
                    tlkDesc.setown(deserializePartFileDescriptor(data));
                    unsigned c;
                    data.read(c);
                    while (c--)
                    {
                        RemoteFilename rf;
                        rf.deserialize(data);
                        if (!existingTlkIFile)
                        {
                            Owned<IFile> iFile = createIFile(rf);
                            if (iFile->exists())
                                existingTlkIFile.set(iFile);
                        }
                    }
                    if (!existingTlkIFile)
                        throw MakeActivityException(this, TE_FileNotFound, "Top level key part does not exist, for key");
                }
            }
        }
        reportOverflow = false;
    }
    void open(IPartDescriptor &partDesc, bool isTlk)
    {
        StringBuffer partFname;
        getPartFilename(partDesc, 0, partFname);
        bool compress=false;
        bool isVariable = false;
        unsigned maxDiskRecordSize;
        IOutputMetaData * diskSize = helper->queryDiskRecordSize();
        //Need to adjust the size if the last field is used in the special fileposition location.
        size32_t fileposSize = hasTrailingFileposition(diskSize->queryTypeInfo()) ? sizeof(offset_t) : 0;
        assertex(!(diskSize->getMetaFlags() & MDFneedserializedisk));
        keyedSize = helper->getKeyedSize();
        if (keyedSize == (unsigned) -1)
        {
            // For some reason, if there is no payload, getKeyedSize returns -1
            const RtlRecord &indexRecord = diskSize->queryRecordAccessor(true);
            keyedSize = indexRecord.getFixedOffset(indexRecord.getNumKeyedFields());
        }
        if (isTlk)
        {
            // The TLK only needs to store keyed fields, and can thus be a fixed-size index 
            // even though the main index parts are variable size
            maxDiskRecordSize = keyedSize;
        }
        else if (diskSize->isVariableSize())
        {
            if (TIWmaxlength & helper->getFlags())
                maxDiskRecordSize = helper->getMaxKeySize();
            else
                maxDiskRecordSize = KEYBUILD_MAXLENGTH; // Note that this gets overwritten later with actual maximum length
            isVariable = true;
        }
        else
            maxDiskRecordSize = diskSize->getFixedSize() - fileposSize;
        maxRecordSizeSeen = 0;

        ActPrintLog("INDEXWRITE: created fixed output stream %s", partFname.str());
        needsSeek = true;
        unsigned flags = COL_PREFIX;
        if (TIWrowcompress & helper->getFlags())
            flags |= HTREE_COMPRESSED_KEY|HTREE_QUICK_COMPRESSED_KEY;
        else if (!(TIWnolzwcompress & helper->getFlags()))
            flags |= HTREE_COMPRESSED_KEY;
        if (!isLocal)
            flags |= HTREE_FULLSORT_KEY;
        if (isVariable)
            flags |= HTREE_VARSIZE;
        if (isTlk)
            flags |= HTREE_TOPLEVEL_KEY;
        buildUserMetadata(metadata, helper, indexCompressionType.str());
        buildLayoutMetadata(metadata);
        // NOTE - if you add any more flags here, be sure to update checkReservedMetadataName
        unsigned nodeSize = metadata->getPropInt("_nodeSize", NODESIZE);
        bool defaultNoSeekForDestination = false;
        IPropertyTree const &outputProperties = partDesc.queryOwner().queryProperties();
        const char *externalPlaneName = outputProperties.queryProp("@externalPlane");
        if (externalPlaneName)
        {
            Owned<const IStoragePlane> plane = getDataStoragePlane(externalPlaneName, false);
            if (shouldUseNoSeekIndexBuild(plane.get()))
                defaultNoSeekForDestination = true;
        }
        else if (!outputProperties.getPropBool("@external"))
        {
            for (unsigned copy = 0; copy < partDesc.numCopies(); copy++)
            {
                unsigned clusterNum = partDesc.copyClusterNum(copy);
                StringBuffer destinationPlane;
                partDesc.queryOwner().queryClusterNum(clusterNum)->getGroupName(destinationPlane);
                Owned<const IStoragePlane> plane = getDataStoragePlane(destinationPlane.str(), false);
                if (shouldUseNoSeekIndexBuild(plane.get()))
                {
                    defaultNoSeekForDestination = true;
                    break;
                }
            }
        }
        if (metadata->getPropBool("_noSeek", defaultNoSeek || defaultNoSeekForDestination))
        {
            flags |= TRAILING_HEADER_ONLY;
            needsSeek = false;
        }
        if (metadata->getPropBool("_useTrailingHeader", true))
            flags |= USE_TRAILING_HEADER;
        unsigned twFlags = isUrl(partFname) ? TW_Direct : TW_RenameToPrimary;
        OwnedIFileIO builderIFileIO = createMultipleWrite(this, partDesc, twFlags, compress, NULL, this, &abortSoon);
        Owned<IFileIOStream> out = createBufferedIOStream(builderIFileIO, 0x100000);
        if (!needsSeek)
            out.setown(createNoSeekIOStream(out));
        maxRecordSizeSeen = 0;
        {
            CriticalBlock b(builderCS);
            KeyBuilderOptions options(flags, maxDiskRecordSize, nodeSize, helper->getKeyedSize(), helper);
            options.startSequence = isTlk ? 0 : totalCount;
            options.setCompression(indexCompressionType);
            options.enforceOrder = !isTlk;
            options.isTLK = isTlk;
            builder.setown(createKeyBuilder(out, options));
        }
    }
    void buildLayoutMetadata(Owned<IPropertyTree> & metadata)
    {
        if(!metadata) metadata.setown(createPTree("metadata"));
        metadata->setProp("_record_ECL", helper->queryRecordECL());

        setRtlFormat(*metadata, helper->queryDiskRecordSize());
    }
    void close(IPartDescriptor &partDesc, unsigned &crc, bool isTLK)
    {
        StringBuffer partFname;
        getPartFilename(partDesc, 0, partFname);
        Owned<IException> e;
        try
        {
            if (builder)
            {
                // Clear out builder before merging builder stats into inactive stats
                // so that gatherActiveStatistics doesn't also merge builder stats.
                Owned<IKeyBuilder> tmpBuilder;
                {
                    CriticalBlock b(builderCS);
                    tmpBuilder.setown(builder.getClear());
                }
                if (tmpBuilder)
                {
                    tmpBuilder->finish(metadata, &crc, maxRecordSizeSeen, nullptr);
                    // Get the disk size from the builder before merging stats
                    mergeStats(inactiveStats, tmpBuilder, indexWriteActivityStatistics);
                    if (!needsSeek) // if seek needed, can't use StSizeDiskWrite, leave unset and verifyFileSize will use IFile::size()
                    {
                        offset_t diskSize = tmpBuilder->getStatistic(StSizeDiskWrite);
                        if (isTLK)
                            tlkDiskSize = diskSize;
                        else
                            partDiskSize = diskSize;
                    }
                }
            }
        }
        catch (IException *_e)
        {
            ActPrintLog(_e, "Error closing file: %s", partFname.str());
            abortSoon = true;
            e.setown(_e);
        }
        catch (CATCHALL)
        {
            abortSoon = true;
            e.setown(MakeActivityException(this, 0, "INDEXWRITE: Error closing file: %s - unknown exception", partFname.str()));
        }
        metadata.clear();
        if (abortSoon)
            removeFiles(partDesc);
        if (e)
            throw LINK(e);
    }
    void removeFiles(IPartDescriptor &partDesc)
    {
        StringBuffer partFname;
        getPartFilename(partDesc, 0, partFname);
        Owned<IFile> primary = createIFile(partFname.str());
        try { primary->remove(); }
        catch (IException *e) { ActPrintLog(e, "Failed to remove file: %s", partFname.str()); e->Release(); }
        catch (CATCHALL) { ActPrintLog("Failed to remove: %s", partFname.str()); }
    }
    virtual unsigned __int64 createBlob(size32_t size, const void * ptr)
    {
        originalBlobSize += size;
        return builder->createBlob(size, (const char *) ptr);
    }
    virtual void process() override
    {
        ::ActPrintLog(this, thorDetailedLogLevel, "INDEXWRITE: Start");
        init();

        IRowStream *stream = inputStream;
        outRowAllocator.setown(getRowAllocator(helper->queryDiskRecordSize()));
        start();

        if (ensureStartFTLookAhead(0))
            setLookAhead(0, createRowStreamLookAhead(this, inputStream, queryRowInterfaces(input), INDEXWRITE_SMART_BUFFER_SIZE, ::canStall(input), false, RCUNBOUND, this), false);

        if (refactor)
        {
            assertex(isLocal);
            if (active)
            {
                unsigned targetWidth = partDesc->queryOwner().numParts()-(buildTlk?1:0);
                assertex(0 == container.queryJob().querySlaves() % targetWidth);
                unsigned partsPerNode = container.queryJob().querySlaves() / targetWidth;
                unsigned myPart = queryJobChannel().queryMyRank();

                IArrayOf<IRowStream> streams;
                streams.append(*LINK(stream));
                --partsPerNode;

 // Should this be merging 1,11,21,31 etc.
                unsigned p=0;
                unsigned fromPart = targetWidth+1 + (partsPerNode * (myPart-1));
                for (; p<partsPerNode; p++)
                {
                    streams.append(*createRowStreamFromNode(*this, fromPart++, queryJobChannel().queryJobComm(), mpTag, abortSoon));
                }
                ICompare *icompare = helper->queryCompare();
                assertex(icompare);
                Owned<IRowLinkCounter> linkCounter = new CThorRowLinkCounter;
                myInputStream.setown(createRowStreamMerger(streams.ordinality(), streams.getArray(), icompare, false, linkCounter));
                stream = myInputStream;
            }
            else // serve nodes, creating merged parts
                rowServer.setown(createRowServer(this, stream, queryJobChannel().queryJobComm(), mpTag));
        }
        processed = THORDATALINK_STARTED;

        // single part key support
        // has to serially pull all data fron nodes 2-N
        // nodes 2-N, could/should start pushing some data (as it's supposed to be small) to cut down on serial nature.
        unsigned node = queryJobChannel().queryMyRank();
        if (singlePartKey)
        {
            if (1 == node)
            {
                try
                {
                    open(*partDesc, false);
                    for (;;)
                    {
                        OwnedConstThorRow row = inputStream->ungroupedNextRow();
                        if (!row)
                            break;
                        if (abortSoon) return;
                        processRow(row);
                    }

                    unsigned node = 2;
                    while (node <= container.queryJob().querySlaves())
                    {
                        Linked<IOutputRowDeserializer> deserializer = ::queryRowDeserializer(input);
                        CMessageBuffer mb;
                        Owned<IBufferedSerialInputStream> stream = createMemoryBufferSerialStream(mb);
                        CThorStreamDeserializerSource rowSource;
                        rowSource.setStream(stream);
                        bool successSR;
                        for (;;)
                        {
                            {
                                BooleanOnOff tf(receivingTag2);
                                successSR = queryJobChannel().queryJobComm().sendRecv(mb, node, mpTag2);
                            }
                            if (successSR)
                            {
                                if (rowSource.eos())
                                    break;
                                Linked<IEngineRowAllocator> allocator = ::queryRowAllocator(input);
                                do
                                {
                                    RtlDynamicRowBuilder rowBuilder(allocator);
                                    size32_t sz = deserializer->deserialize(rowBuilder, rowSource);
                                    OwnedConstThorRow fRow = rowBuilder.finalizeRowClear(sz);
                                    processRow(fRow);
                                }
                                while (!rowSource.eos());
                            }
                        }
                        node++;
                    }
                }
                catch (CATCHALL)
                {
                    close(*partDesc, partCrc, false);
                    throw;
                }
                close(*partDesc, partCrc, false);
                stop();
            }
            else
            {
                CMessageBuffer mb;
                CMemoryRowSerializer mbs(mb);
                Linked<IOutputRowSerializer> serializer = ::queryRowSerializer(input);
                for (;;)
                {
                    BooleanOnOff tf(receivingTag2);
                    if (queryJobChannel().queryJobComm().recv(mb, 1, mpTag2)) // node 1 asking for more..
                    {
                        if (abortSoon) break;
                        mb.clear();
                        do
                        {
                            OwnedConstThorRow row = inputStream->ungroupedNextRow();
                            if (!row) break;
                            serializer->serialize(mbs, (const byte *)row.get());
                        } while (mb.length() < SINGLEPART_KEY_TRANSFER_SIZE); // NB: at least one row
                        if (!queryJobChannel().queryJobComm().reply(mb))
                            throw MakeThorException(0, "Failed to send index data to node 1, from node %d", node);
                        if (0 == mb.length())
                            break;
                    }
                }
            }
        }
        else
        {
            if (!refactor || active)
            {
                try
                {
                    StringBuffer partFname;
                    getPartFilename(*partDesc, 0, partFname);
                    ::ActPrintLog(this, thorDetailedLogLevel, "INDEXWRITE: process: handling fname : %s", partFname.str());
                    open(*partDesc, false);

                    BooleanOnOff tf(receiving);
                    if (!refactor || !active)
                        receiving = false;
                    do
                    {
                        OwnedConstThorRow row = inputStream->ungroupedNextRow();
                        if (!row)
                            break;
                        processRow(row);
                    } while (!abortSoon);
                }
                catch (CATCHALL)
                {
                    close(*partDesc, partCrc, false);
                    throw;
                }
                close(*partDesc, partCrc, false);
                stop();

                ActPrintLog("INDEXWRITE: Wrote %" RCPF "d records", processed & THORDATALINK_COUNT_MASK);

                if (buildTlk)
                {
                    ::ActPrintLog(this, thorDetailedLogLevel, "INDEXWRITE: sending rows");
                    NodeInfoArray tlkRows;

                    CMessageBuffer msg;
                    MemoryAttr dummyRow;
                    if (firstNode())
                    {
                        if (isLocal)
                        {
                            size32_t minSz = helper->queryDiskRecordSize()->getMinRecordSize();
                            if (hasTrailingFileposition(helper->queryDiskRecordSize()->queryTypeInfo()))
                                minSz -= sizeof(offset_t);
                            // dummyRow used if isLocal and a slave had no rows
                            dummyRow.allocate(minSz);
                            memset(dummyRow.mem(), 0xff, minSz);

                        }
                        if (processed & THORDATALINK_COUNT_MASK)
                        {
                            if (enableTlkPart0)
                                tlkRows.append(* new CNodeInfo(0, firstRow.get(), keyedSize, totalCount));
                            tlkRows.append(* new CNodeInfo(1, lastRow.get(), keyedSize, totalCount));
                        }
                        else if (isLocal)
                        {
                            // if a local key TLK (including PARTITION keys), need an entry per part
                            if (enableTlkPart0)
                                tlkRows.append(* new CNodeInfo(0, dummyRow.get(), keyedSize, totalCount));
                            tlkRows.append(* new CNodeInfo(1, dummyRow.get(), keyedSize, totalCount));
                        }
                    }
                    else
                    {
                        if (processed & THORDATALINK_COUNT_MASK)
                        {
                            CNodeInfo row(queryJobChannel().queryMyRank(), lastRow.get(), keyedSize, totalCount);
                            row.serialize(msg);
                        }
                        queryJobChannel().queryJobComm().send(msg, 1, mpTag);
                    }

                    if (firstNode())
                    {
                        ::ActPrintLog(this, thorDetailedLogLevel, "INDEXWRITE: Waiting on tlk to complete");

                        // JCSMORE if refactor==true, is rowsToReceive here right??
                        unsigned rowsToReceive = (refactor ? (tlkDesc->queryOwner().numParts()-1) : container.queryJob().querySlaves()) -1; // -1 'cos got my own in array already
                        ActPrintLog("INDEXWRITE: will wait for info from %d slaves before writing TLK", rowsToReceive);

                        while (rowsToReceive--)
                        {
                            msg.clear();
                            rank_t sender;
                            receiveMsg(msg, RANK_ALL, mpTag, &sender);
                            if (abortSoon)
                                return;
                            if (msg.length())
                            {
                                CNodeInfo *ni = new CNodeInfo();
                                ni->deserialize(msg);
                                tlkRows.append(*ni);
                            }
                            else if (isLocal)
                            {
                                // if a local key TLK (including PARTITION keys), need an entry per part
                                CNodeInfo *ni = new CNodeInfo(sender, dummyRow.get(), keyedSize, totalCount);
                                tlkRows.append(*ni);
                            }
                        }
                        tlkRows.sort(CNodeInfo::compare);

                        StringBuffer path;
                        getPartFilename(*tlkDesc, 0, path);
                        ::ActPrintLog(this, thorDetailedLogLevel, "INDEXWRITE: creating toplevel key file : %s", path.str());
                        try
                        {
                            open(*tlkDesc, true);
                            if (!isLocal && tlkRows.length())
                            {
                                CNodeInfo &lastNode = tlkRows.item(tlkRows.length()-1);
                                memset(lastNode.value, 0xff, lastNode.size);
                            }
                            ForEachItemIn(idx, tlkRows)
                            {
                                CNodeInfo &info = tlkRows.item(idx);
                                builder->processKeyData((char *)info.value, info.pos, info.size);
                                if (info.size > maxRecordSizeSeen)
                                    maxRecordSizeSeen = info.size;
                            }
                            close(*tlkDesc, tlkCrc, true);
                        }
                        catch (CATCHALL)
                        {
                            abortSoon = true;
                            close(*tlkDesc, tlkCrc, true);
                            removeFiles(*partDesc);
                            throw;
                        }
                    }
                }
                else if (!isLocal && firstNode())
                {
                    // if !buildTlk - then copy provided index's tlk.
                    unsigned l;
                    for (l=0; l<tlkDesc->numCopies(); l++)
                    {
                        StringBuffer path;
                        getPartFilename(*tlkDesc, l, path, true);
                        if (0 == l)
                        {
                            ensureDirectoryForFile(path.str());
                            OwnedIFile dstIFile = createIFile(path.str());
                            copyFile(dstIFile, existingTlkIFile);
                        }
                        else
                            doReplicate(this, *tlkDesc, NULL);
                    }
                }
            }
            ::ActPrintLog(this, thorDetailedLogLevel, "INDEXWRITE: All done");
        }
    }
    virtual void endProcess() override
    {
        if (processed & THORDATALINK_STARTED)
        {
            if (!inputStopped) // probably already stopped in process()
                stop();
            processed |= THORDATALINK_STOPPED;
        }
        inputStream = NULL;
    }
    virtual void abort() override
    {
        PARENT::abort();
        cancelReceiveMsg(RANK_ALL, mpTag);
        if (receivingTag2)
            queryJobChannel().queryJobComm().cancel(RANK_ALL, mpTag2);
        if (rowServer)
            rowServer->stop();
    }
    virtual void kill() override
    {
        PARENT::kill();
        if (abortSoon)
        {
            if (partDesc)
                removeFiles(*partDesc);
            if (tlkDesc.get())
                removeFiles(*tlkDesc);
        }
    }
    virtual void processDone(MemoryBuffer &mb) override
    {
        {
            CriticalBlock b(builderCS);
            builder.clear();
        }
        if (refactor && !active)
            return;
        rowcount_t _processed = processed & THORDATALINK_COUNT_MASK;
        mb.append(_processed);
        if (!singlePartKey || firstNode())
        {
            StringBuffer partFname;
            getPartFilename(*partDesc, 0, partFname);
            Owned<IFile> ifile = createIFile(partFname.str());
            partDiskSize = verifyFileSize(ifile, partDiskSize);
            mb.append(partDiskSize);
            CDateTime createTime, modifiedTime, accessedTime;
            ifile->getTime(&createTime, &modifiedTime, &accessedTime);
            modifiedTime.serialize(mb);
            mb.append(partCrc);
            mb.append(uncompressedSize);
            mb.append(originalBlobSize);
            mb.append(inactiveStats.getStatisticValue(StSizeOffsetBranches));
            mb.append(inactiveStats.getStatisticValue(StSizeOffsetRoot));
            if (!singlePartKey && firstNode() && buildTlk)
            {
                mb.append(tlkCrc);
                StringBuffer path;
                getPartFilename(*tlkDesc, 0, path);
                ifile.setown(createIFile(path.str()));
                tlkDiskSize = verifyFileSize(ifile, tlkDiskSize);
                mb.append(tlkDiskSize);
                ifile->getTime(&createTime, &modifiedTime, &accessedTime);
                modifiedTime.serialize(mb);
            }
        }
    }

    inline void processRow(const void *row)
    {
        // Extract the file position and insert the sequence number and other rollups...
        unsigned __int64 fpos;
        RtlDynamicRowBuilder lastRowBuilder(outRowAllocator);
        lastRowSize = helper->transform(lastRowBuilder, row, this, fpos);
        lastRow.setown(lastRowBuilder.finalizeRowClear(lastRowSize));
        uncompressedSize += (lastRowSize + 8); // Fileposition is always stored.....

        // NB: result of transform is serialized
        if (enableTlkPart0 && needFirstRow)
        {
            needFirstRow = false;
            firstRow.set(lastRow);
            firstRowSize = lastRowSize;
        }
        if (reportOverflow && totalCount == I64C(0x100000000))
        {
            Owned<IThorException> e = MakeActivityWarning(this, TE_MoxieIndarOverflow, "Moxie indar sequence number has overflowed");
            fireException(e);
            reportOverflow = false;
        }
        builder->processKeyData((const char *)lastRow.get(), fpos, lastRowSize);
        if (lastRowSize > maxRecordSizeSeen)
            maxRecordSizeSeen = lastRowSize;
        processed++;
        totalCount++;
        if (singlePartKey && !fewcapwarned && totalCount>(FEWWARNCAP*0x100000))
        {
            fewcapwarned = true;
            Owned<IThorException> e = MakeActivityWarning(this, TE_BuildIndexFewExcess, "BUILDINDEX: building single part key because marked as 'FEW' but row count in excess of %dM", FEWWARNCAP);
            fireException(e);
        }
    }
    virtual void onInputFinished(rowcount_t finalcount) override
    {
        if (!sizeSignalled)
        {
            sizeSignalled = true;
            ActPrintLog("finished input %" RCPF "d", finalcount);
        }
    }
    virtual void gatherActiveStats(CRuntimeStatisticCollection &activeStats) const
    {
        PARENT::gatherActiveStats(activeStats);
        {
            CriticalBlock b(builderCS);
            if (builder)
                mergeStats(activeStats, builder, indexWriteActivityStatistics);
        }
        activeStats.setStatistic(StPerReplicated, replicateDone);
    }

// ICopyFileProgress
    virtual CFPmode onProgress(unsigned __int64 sizeDone, unsigned __int64 totalSize) override
    {
        replicateDone = sizeDone ? ((unsigned)(sizeDone*100/totalSize)) : 0;
        return abortSoon?CFPstop:CFPcontinue;
    }
};

CActivityBase *createIndexWriteSlave(CGraphElementBase *container)
{
    return new IndexWriteSlaveActivity(container);
}
