import { test, expect } from "./fixtures";

test.describe("V9 Activities", () => {

    test.beforeEach(async ({ page }) => {
        await page.goto("index.html#/activities");
        await page.waitForLoadState("networkidle");
    });

    test("Activities page loads and displays core elements", async ({ page }) => {
        const refresh = page.getByRole("button", { name: "Refresh" });
        await expect(refresh).toBeVisible();
        await expect(page.getByText("Disk Usage")).toBeVisible();
        await expect(page.getByLabel("Activities").getByText("Activities")).toBeVisible();
        await expect(page.getByRole("group").filter({ hasText: "%hthor" })).toBeVisible();
        await expect(page.getByRole("group").filter({ hasText: "%hthor" }).getByLabel("Maximize")).toBeVisible();
        const heading = page.getByLabel("ECLCCserver - myeclccserver", { exact: true });
        const card = page.getByRole("group").filter({ has: heading });
        await expect(card.locator("path").first()).toBeVisible();
        await expect(heading).toBeVisible();
        const cardActions = card.getByRole("toolbar", { name: "Card actions", exact: true });
        await expect(cardActions.getByRole("button", { name: "Open", exact: true })).toBeVisible();
        await expect(cardActions.getByRole("button", { name: "Clear", exact: true })).toBeVisible();
    });

    test("pause/unpause", async ({ page, browserName }) => {
        const refresh = page.getByRole("button", { name: "Refresh" });
        const card = page.getByRole("group").filter({ hasText: "RoxieServer" }).first();
        const icon = card.getByRole("img");
        await expect(icon).toBeVisible();
        if (browserName === "chromium") {
            const currentState = await icon.getAttribute("aria-label");
            if (currentState !== "Active") {
                test.skip(true, "RoxieServer is not in Active state - cannot test pause/unpause");
            }
            await expect(icon).toHaveAttribute("aria-label", "Active");

            const pauseBtn = card.getByLabel("Pause");
            await expect(pauseBtn).toBeVisible();
            await pauseBtn.click();
            await refresh.click();
            await expect(icon).toHaveAttribute("aria-label", "Stopped", { timeout: 5000 });

            const resumeBtn = card.getByRole("toolbar", { name: "Card actions", exact: true })
                .getByRole("button", { name: "Resume", exact: true });
            await expect(resumeBtn).toBeVisible();
            await resumeBtn.click();
            await refresh.click();
            await expect(icon).toHaveAttribute("aria-label", "Active", { timeout: 5000 });
        }
    });
});
