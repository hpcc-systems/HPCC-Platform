// Verify that a join key nested in a ROW can be serialized independently
// of the other fields in that ROW.
#option('convertJoinToLookup', 0);
#option('noAllToLookupConversion', 1);

nestedRec := RECORD
    UNSIGNED4 id;
    STRING1000 payload;
END;

parentRec := RECORD
    nestedRec myRow;
END;

lhs := DATASET([
    {{1, 'left payload 1'}},
    {{2, 'left payload 2'}}
], parentRec);

rhs := DATASET([
    {{1, 'right payload 1'}},
    {{3, 'right payload 3'}}
], parentRec);

resultRec := RECORD
    UNSIGNED4 id;
    STRING1000 leftPayload;
    STRING1000 rightPayload;
END;

joined := JOIN(lhs, rhs, LEFT.myRow.id = RIGHT.myRow.id,
               TRANSFORM(resultRec,
                   SELF.id := LEFT.myRow.id;
                   SELF.leftPayload := LEFT.myRow.payload;
                   SELF.rightPayload := RIGHT.myRow.payload));

OUTPUT(SORT(joined, id));
