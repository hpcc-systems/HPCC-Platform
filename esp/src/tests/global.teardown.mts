import { test as teardown } from "@playwright/test";
import { baseURL, userID, password, dfuState, loadDFUWUs } from "./global";
import { teardownWorkunits } from "./global.workunits";

teardown("Teardown", async ({ }) => {
    loadDFUWUs();
    await teardownWorkunits(baseURL, userID, password, dfuState);
});
