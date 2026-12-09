import { test, expect } from "./fixtures";
import { SMCService, Workunit } from "@hpcc-js/comms";
import { baseURL, userID, password, ecl } from "./global";

test.describe("V9 Activities queue status", () => {
    test("paused target cluster with running jobs", async ({ page, browserName }) => {
        test.skip(browserName !== "chromium", "Only one browser may change the Thor queue state");
        test.setTimeout(60_000);

        const connection = { baseUrl: baseURL, userID: userID || browserName, password };
        const smc = new SMCService(connection);
        const activity = await smc.Activity({});
        const cluster = activity.ThorClusterList.TargetCluster.find(tc => tc.ClusterName === "thor");
        expect(cluster, "The test requires the thor target cluster").toBeDefined();
        if (!cluster) {
            throw new Error("The thor target cluster is missing");
        }
        expect(cluster.ClusterStatus, "The test requires an active Thor queue").toBe(0);
        expect(activity.Running.ActiveWorkunit.filter(wu =>
            wu.Server === "ThorMaster" && wu.Instance === cluster.ClusterName
        ), "The test requires an idle Thor queue").toHaveLength(0);

        const queue = {
            Cluster: cluster.ClusterName,
            QueueName: cluster.QueueName,
            ServerType: "ThorMaster"
        };
        let wu: Workunit | undefined;
        try {
            await smc.PauseQueue(queue);
            wu = await Workunit.submit(connection, cluster.ClusterName, ecl.queueStatus);
            await wu.update({ Jobname: "queue-status-regression" });
            await smc.ResumeQueue(queue);
            await expect.poll(async () => {
                const current = await smc.Activity({});
                const executing = current.Running.ActiveWorkunit.some(item =>
                    item.Wuid === wu.Wuid && item.Server === "ThorMaster"
                    && item.TargetClusterName === cluster.ClusterName && !!item.GraphName
                );
                if (executing) {
                    return true;
                }
                await wu.refresh();
                if (wu.isComplete()) {
                    throw new Error(`Workunit ${wu.Wuid} ended in state ${wu.State} before its executing Thor graph was observed`);
                }
                return false;
            }, { timeout: 20_000, intervals: [100] }).toBe(true);
            await smc.PauseQueue(queue);
            await expect.poll(async () => {
                const paused = await smc.Activity({});
                return paused.ThorClusterList.TargetCluster.find(tc =>
                    tc.ClusterName === cluster.ClusterName
                )?.ClusterStatus;
            }, { timeout: 5_000, intervals: [100] }).toBe(1);

            await page.goto("index.html#/activities");
            const card = page.getByRole("group").filter({
                has: page.getByText(`ThorMaster - ${cluster.ClusterName}`, { exact: true })
            });
            await expect(card.getByRole("img", { name: "Stopped", exact: true })).toBeVisible();
            const queueActions = card.getByRole("toolbar", { name: "Card actions", exact: true });
            await expect(queueActions.getByRole("button", { name: "Resume", exact: true })).toBeVisible();
            await expect(queueActions.getByRole("button", { name: "Pause", exact: true })).toHaveCount(0);
        } finally {
            try {
                await smc.ResumeQueue(queue);
            } finally {
                if (wu) {
                    await wu.refresh();
                    if (!wu.isComplete()) {
                        await wu.abort();
                    }
                    await expect.poll(async () => {
                        await wu.refresh();
                        return wu.isComplete();
                    }, { timeout: 15_000, intervals: [250] }).toBe(true);
                    await wu.delete();
                }
            }
        }
    });
});
