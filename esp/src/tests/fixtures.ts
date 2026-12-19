import { test as base, Page } from "@playwright/test";

// Extend base test with custom fixtures
export const test = base.extend({
    context: async ({ context }, use) => {
        // Disable CSS animations and transitions for faster, more stable tests
        await context.addInitScript(() => {
            const style = document.createElement("style");
            style.textContent = "* { transition: none !important; animation: none !important; }";
            document.head?.appendChild(style);
        });

        await use(context);
    }
});

// CommandBarV9 collapses toolbar items into a "More items" overflow menu when
// the toolbar is too narrow to fit them all. Open it (if present) so overflowed
// menuitems are also discoverable, avoiding viewport-width flakiness.
export async function openOverflowMenu(page: Page) {
    const overflowButton = page.locator("button[aria-label='More items']");
    if (await overflowButton.isVisible()) {
        await overflowButton.click();
    }
}

// The tab overflow trigger (aria-label "N more menu items", see OverflowMenu.tsx)
// is rendered with an explicit role="menuItem", so getByRole("button") never
// matches it. Locate it by its popup attribute and label instead.
export function tabOverflowButton(page: Page) {
    return page.locator("button[aria-haspopup='menu'][aria-label$=' more menu items']");
}

// TabList similarly collapses tabs into an overflow menu when there are too
// many to fit. Click the tab directly if visible, otherwise open the overflow
// menu and click it there, avoiding viewport-width flakiness.
export async function clickTab(page: Page, tabName: string) {
    const escapedName = tabName.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    const countedName = new RegExp(`^${escapedName}(?:\\s*\\(\\d+\\))?$`);
    const directTab = page.getByRole("tab", { name: countedName }).first();
    if (await directTab.isVisible({ timeout: 1000 }).catch(() => false)) {
        await directTab.click();
        return;
    }

    const overflowButton = tabOverflowButton(page);
    if (await overflowButton.isVisible({ timeout: 1000 }).catch(() => false)) {
        await overflowButton.click();
        await page.getByRole("menuitem", { name: countedName }).click();
    } else {
        // Fallback to direct click if overflow menu not found
        await directTab.click();
    }
}

export { expect } from "@playwright/test";
