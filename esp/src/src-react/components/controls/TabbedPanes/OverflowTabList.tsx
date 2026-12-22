import * as React from "react";
import { Overflow, OverflowItem, SelectTabData, SelectTabEvent, Tab, TabList, Tooltip } from "@fluentui/react-components";
import { Count } from "./Count";
import { TabInfo } from "./TabInfo";
import { OverflowMenu } from "../OverflowMenu";

export interface OverflowTabListProps {
    tabs: TabInfo[];
    selected: string;
    onTabSelect: (tab: TabInfo) => void;
    size?: "small" | "medium" | "large";
}

export const OverflowTabList: React.FunctionComponent<OverflowTabListProps> = ({
    tabs,
    selected,
    onTabSelect,
    size = "medium"
}) => {

    const tabsKey = React.useMemo(() => {
        return tabs.map(t => `${t.id}:${t.label}:${t.count ?? ""}`).join("|");
    }, [tabs]);

    const [overflowItems, tabsIndex] = React.useMemo(() => {
        const tabsIndex = {};
        return [tabs.map(tab => {
            tabsIndex[tab.id] = tab;
            const overflowTab = <Tab value={tab.id} icon={tab.icon} disabled={tab.disabled}>{tab.label}<Count value={tab.count} /></Tab>;
            return <OverflowItem key={tab.id} id={tab.id} priority={tab.id === selected ? 2 : 1}>
                {tab.tooltipText
                    ? <Tooltip content={tab.tooltipText} relationship="label">{overflowTab}</Tooltip>
                    : overflowTab
                }
            </OverflowItem>;
        }), tabsIndex];
    }, [selected, tabs]);

    const selectTab = React.useCallback((tab: TabInfo) => {
        // Capture the current tab's location at click time; reading it during render can pick up the next tab's
        // url (pushed before the "selected" prop has updated). Also done when re-clicking the selected tab, so
        // it doesn't revert to a stale url.
        const selectedTab = tabsIndex[selected];
        if (selectedTab) {
            selectedTab.__state = `${window.location.hash}${window.location.search}`;
        }
        onTabSelect(tab);
    }, [onTabSelect, selected, tabsIndex]);

    const localTabSelect = React.useCallback((evt: SelectTabEvent, data: SelectTabData) => {
        selectTab(tabsIndex[data.value as string]);
    }, [selectTab, tabsIndex]);

    return <Overflow key={tabsKey} minimumVisible={2}>
        <TabList selectedValue={selected} onTabSelect={localTabSelect} size={size}>
            {...overflowItems}
            <OverflowMenu onMenuSelect={selectTab} menuItems={tabs} />
        </TabList>
    </Overflow>;
};
