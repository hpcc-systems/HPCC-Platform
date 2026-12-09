//fail
#option ('allowKeyedJoins', false);

rec := RECORD
    UNSIGNED4 id;
    UNSIGNED4 grp;
END;

fileRec := RECORD
    UNSIGNED4 id;
    UNSIGNED4 grp;
    UNSIGNED8 filepos {VIRTUAL(FILEPOSITION)};
END;

inputRows := DATASET([{1, 10}, {2, 20}], rec);
sourceFile := DATASET('~regress::allowkeyedjoins::file', fileRec, FLAT);
sourceKey := INDEX(sourceFile, {id, grp, filepos}, '~regress::allowkeyedjoins::key');

joined := JOIN(inputRows, sourceKey, LEFT.id = RIGHT.id) : ONWARNING(4551, ERROR);
OUTPUT(joined);
