/*##############################################################################

    HPCC SYSTEMS software Copyright (C) 2026 HPCC Systems®.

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

#option('convertJoinToLookup', 0);
#option('noAllToLookupConversion', 1);

childRec := RECORD
    UNSIGNED4 id;
END;

parentRec := RECORD
    childRec a;
    childRec b;
    UNSIGNED4 payload; // Keep the record wider than its join key to exercise key serialization.
END;

lhs := DATASET([
    {{1}, {2}, 10},
    {{3}, {4}, 20},
    {{5}, {6}, 30},
    {{8}, {9}, 40},
    {{0}, {0}, 50},
    {{10}, {20}, 60}
], parentRec);

rhs := DATASET([
    {{1}, {2}, 101},
    {{1}, {7}, 102},
    {{3}, {5}, 103},
    {{7}, {6}, 104},
    {{8}, {8}, 105},
    {{9}, {9}, 106},
    {{0}, {0}, 107},
    {{20}, {10}, 108},
    {{1}, {2}, 109}
], parentRec);

joinResult := RECORD
    UNSIGNED4 leftA;
    UNSIGNED4 leftB;
    UNSIGNED4 leftPayload;
    UNSIGNED4 rightPayload;
END;

// Both nested fields have the same leaf name.
joined := JOIN(lhs, rhs, LEFT.a.id = RIGHT.a.id AND LEFT.b.id = RIGHT.b.id,
               TRANSFORM(joinResult,
                   SELF.leftA := LEFT.a.id;
                   SELF.leftB := LEFT.b.id;
                   SELF.leftPayload := LEFT.payload;
                   SELF.rightPayload := RIGHT.payload));
OUTPUT(SORT(joined, leftA, leftB, rightPayload));
