import { DFUArrayActions, DFUService, DFUWorkunit, Workunit } from "../node_modules/@hpcc-js/comms/dist/node/index.js";
import type { DFUWorkunit as DFUWorkunitType, Workunit as WorkunitType } from "@hpcc-js/comms";

export async function submitWorkunit(baseURL: string, userID: string, password: string, ecl: string): Promise<WorkunitType> {
    const wu = await Workunit.submit({ baseUrl: baseURL, userID, password }, "thor", ecl);
    wu.update({ Jobname: "global.setup.ts" });
    console.log(`    ${wu.Wuid}`);
    return wu.watchUntilComplete();
}

export async function desprayWorkunit(baseURL: string, userID: string, password: string, browserName: string, sourceLogicalName: string, idx: number): Promise<DFUWorkunitType> {
    const wu = await DFUWorkunit.despray({ baseUrl: baseURL, userID, password }, {
        destGroup: "mydropzone",
        destIP: "",
        destPath: `${process.env.HPCC_TEST_DROPZONE ?? "/var/lib/HPCCSystems/mydropzone"}/${browserName}_${sourceLogicalName}_${idx}`,
        sourceLogicalName,
        overwrite: false,
        SingleConnection: false,
        wrap: false
    });
    console.log(`    ${wu.ID}`);
    return wu.watchUntilComplete();
}

export async function teardownWorkunits(baseURL: string, userID: string, password: string, dfuState: { dfuWus: Record<string, Array<{ Wuid: string }>> }): Promise<void> {
    const dfuService = new DFUService({ baseUrl: baseURL, userID, password });
    console.log("Teardown WUs:");
    const wus = await Workunit.query({ baseUrl: baseURL, userID, password }, { Jobname: "global.setup.ts" });
    for (const wu of wus) {
        console.log(`    ${wu.Wuid}`);
        for (const result of await wu.fetchResults()) {
            if (result.FileName) {
                console.log(`        ${result.FileName}`);
                await dfuService.DFUArrayAction({ Type: DFUArrayActions.Delete, LogicalFiles: { Item: [result.FileName] } });
            }
        }
        await wu.delete();
    }

    console.log("Teardown DFU WUs:");
    for (const storedDFUDatas of Object.values(dfuState.dfuWus)) {
        for (const storedDFUData of storedDFUDatas) {
            console.log(`    ${storedDFUData.Wuid}`);
            const wu = await DFUWorkunit.attach({ baseUrl: baseURL, userID, password }, storedDFUData.Wuid);
            await wu.delete();
        }
    }
    console.log("");
}
