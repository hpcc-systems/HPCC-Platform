import { test as setup } from "@playwright/test";
import type { Workunit as WorkunitType, DFUWorkunit as DFUWorkunitType } from "@hpcc-js/comms";
import { baseURL, userID, password, ecl, saveDFUWUs, saveWUs, setDFUWU, setWU } from "./global";
import { desprayWorkunit, submitWorkunit } from "./global.workunits";

async function submit(browserName: string, ecl: string): Promise<WorkunitType> {
    return submitWorkunit(baseURL, userID || browserName, password, ecl);
}

let idx = 0;
async function despray(browserName: string, sourceLogicalName: string): Promise<DFUWorkunitType> {
    return desprayWorkunit(baseURL, userID || browserName, password, browserName, sourceLogicalName, ++idx);
}

const browsers = ["chromium", "firefox", "webkit"];
setup("Setup", async () => {
    console.log("Setup WUs:");
    const jobs: Promise<WorkunitType>[] = [];
    browsers.forEach(browserName => {
        jobs.push(submit(browserName, ecl.helloWorld));
        jobs.push(submit(browserName, ecl.normDenorm));
        jobs.push(submit(browserName, ecl.heatmap));
    });
    const wus = await Promise.all(jobs);
    for (const wu of wus) {
        setWU(wu);
    }
    saveWUs();

    console.log("Setup DFU WUs:");
    const sprayJobs: Promise<DFUWorkunitType>[] = [];
    browsers.forEach(browserName => {
        sprayJobs.push(despray(browserName, "thor::global::setup::ts::ParentDataReady"));
    });
    const dfuWus = await Promise.all(sprayJobs);
    for (const wu of dfuWus) {
        setDFUWU(wu);
    }
    saveDFUWUs();

    console.log("");
});
