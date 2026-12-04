import * as React from "react";
import { CommandBar, ContextualMenuItemType, ICommandBarItemProps } from "./CommandBarV9";
import { makeStyles, SearchBox, SearchBoxChangeEvent, ToggleButton, Tooltip } from "@fluentui/react-components";
import { useConst } from "@fluentui/react-hooks";
import { TextCaseTitleRegular, TextCaseTitleFilled, BranchForkHintRegular, BranchForkFilled, TextWholeWordFilled, TextWholeWordRegular, FilterRegular } from "@fluentui/react-icons";
import { WorkunitsServiceEx, IScope } from "@hpcc-js/comms";
import { Table } from "@hpcc-js/dgrid";
import { scopedLogger } from "@hpcc-js/util";
import nlsHPCC from "src/nlsHPCC";
import { WUTimelineNoFetch } from "src/Timings";
import * as Utility from "src/Utility";
import { userKeyValStore } from "src/KeyValStore";
import { useMetricsViews, useWUQueryMetrics, scopeFilterMetrics, scopeFilterLogicalGraph, GLOBAL_FAKE_ID, METRICS_GRAPH_SHOW_TOOLTIP, METRICS_UNIFORM_TIME_UNITS } from "../hooks/metrics";
import { useUserStore } from "../hooks/store";
import { HolyGrail } from "../layouts/HolyGrail";
import { AutosizeHpccJSComponent } from "../layouts/HpccJSAdapter";
import { DockPanel, DockPanelItem, ResetableDockPanel } from "../layouts/DockPanel";
import { pushUrl, replaceUrl } from "../util/history";
import { debounce } from "../util/throttle";
import { ErrorBoundary } from "../util/errorBoundary";
import { MetricsOptions } from "./MetricsOptions";
import { MetricsPropertiesTables } from "./MetricsPropertiesTables";
import { MetricsSQL } from "./MetricsSQL";
import { ScopesTable } from "./MetricsScopes";
import { useMetricsGraphData, MetricsGraph, calcLineage, idsToScopes } from "./MetricsGraph";
import { MetricsTooltip } from "./MetricsGraphTooltip";
import { MetricsHeatmap } from "./MetricsHeatmap";
import { MetricsNodeHotspot } from "./MetricsNodeHotspot";
import { useUserTheme } from "../hooks/theme";

const logger = scopedLogger("src-react/components/Metrics.tsx");

const filterIcon = <FilterRegular />;

const useStyles = makeStyles({
    searchBox: {
        width: "100%",
        maxWidth: "none"
    }
});

type SelectedMetricsSource = "" | "scopesTable" | "scopesSqlTable" | "metricGraphWidget" | "hotspot" | "heatmap" | "nodeHotspot" | "reset";
const TIMELINE_FIXEDHEIGHT = 152;
const METRICS_SHOWTIMELINE = "metrics_showTimeline";

export function resetMetricsOptions() {
    const store = userKeyValStore();
    return store?.delete(METRICS_SHOWTIMELINE);
}

function scopeSelectionIds(scope: IScope): string[] {
    return [scope.id, scope.name]
        .filter((id): id is string => typeof id === "string" && id.length > 0);
}

interface MetricsProps {
    wuid: string;
    logicalGraph?: boolean;
    targetsRoxie?: boolean;
    querySet?: string;
    queryId?: string;
    parentUrl?: string;
    viewSelection?: string;
    lineageSelection?: string;
    selection?: string[];
}

export const Metrics: React.FunctionComponent<MetricsProps> = ({
    wuid,
    logicalGraph = false,
    targetsRoxie = false,
    querySet = "",
    queryId = "",
    parentUrl = `/workunits/${wuid}/${logicalGraph ? "logicalgraph" : "metrics"}`,
    viewSelection,
    lineageSelection,
    selection
}) => {
    if (querySet && queryId) {
        wuid = "";
    }
    const styles = useStyles();
    const { isDark } = useUserTheme();
    const [selectedMetricsSource, setSelectedMetricsSourceState] = React.useState<SelectedMetricsSource>("");
    const selectedMetricsSourceRef = React.useRef<SelectedMetricsSource>("");
    const setSelectedMetricsSource = React.useCallback((source: SelectedMetricsSource) => {
        selectedMetricsSourceRef.current = source;
        setSelectedMetricsSourceState(source);
    }, []);
    const { metrics, columns, status, refresh } = useWUQueryMetrics(wuid, querySet, queryId, logicalGraph ? scopeFilterLogicalGraph : scopeFilterMetrics);
    const { loaded, viewIds, viewId, setViewId, view, updateView, save } = useMetricsViews(logicalGraph);
    const metricGraphData = useMetricsGraphData(metrics, view, lineageSelection, selection ?? [lineageSelection]);
    const { metricGraph, selectedMetrics, lineageSelectionScope, dot } = metricGraphData;
    const [showMetricOptions, setShowMetricOptions] = React.useState(false);
    const [dockpanel, setDockpanel] = React.useState<ResetableDockPanel>();
    const [hotspots, setHotspots] = React.useState<string>("");
    const [includePendingItems, setIncludePendingItems] = React.useState(true);
    const [matchCase, setMatchCase] = React.useState(false);
    const [matchWholeWord, setMatchWholeWord] = React.useState(false);
    const [showTooltips, setShowTooltips] = useUserStore<boolean>(METRICS_GRAPH_SHOW_TOOLTIP, true);
    const [showTimingInSeconds, setShowTimingInSeconds] = useUserStore<boolean>(METRICS_UNIFORM_TIME_UNITS, false);
    const [showTimeline, setShowTimeline] = useUserStore<boolean>(METRICS_SHOWTIMELINE, true);

    const pushSelectionUrl = React.useCallback((parentUrl: string, viewId: string, lsName?: string, selection?: string[], replace: boolean = false) => {
        const hasLineage = !!lsName?.length;
        const hasSelection = !!selection?.length;
        const viewStr = (!logicalGraph && hasLineage && hasSelection) ? `/${encodeURIComponent(viewId)}` : "";
        const selectedMetrics = idsToScopes(metrics, selection);
        const lineage = metricGraph ? calcLineage(metricGraph, selectedMetrics, lsName) : undefined;
        const lineageSelectionStr = lineage?.lineageSelectionScope?.name?.length ? `/${lineage.lineageSelectionScope.name}` : "";
        const selectionStr = selectedMetrics?.length ? `/${selectedMetrics.map(item => item.id).join(",")}` : "";

        if (replace) {
            replaceUrl(`${parentUrl}${viewStr}${lineageSelectionStr}${selectionStr}`);
        } else {
            pushUrl(`${parentUrl}${viewStr}${lineageSelectionStr}${selectionStr}`);
        }
    }, [logicalGraph, metricGraph, metrics]);

    //  Sync viewId FROM URL prop  ---
    const viewSynced = React.useRef(false);
    const lastExplicitViewSelection = React.useRef<string | undefined>(undefined);
    React.useEffect(() => {
        if (!loaded) return;
        const hasExplicitViewSelection = viewSelection !== undefined;
        const explicitViewSelectionChanged = lastExplicitViewSelection.current !== viewSelection;
        lastExplicitViewSelection.current = viewSelection;

        if (!viewSynced.current) {
            viewSynced.current = true;
            const targetView = viewSelection || "Default";
            const nextViewId = viewIds.includes(targetView) ? targetView : "Default";
            if (viewId !== nextViewId) {
                setViewId(nextViewId);
            }
            return;
        }

        if (hasExplicitViewSelection && explicitViewSelectionChanged) {
            const nextViewId = viewIds.includes(viewSelection) ? viewSelection : "Default";
            if (viewId !== nextViewId) {
                setViewId(nextViewId);
            }
        }
    }, [loaded, viewId, viewSelection, viewIds, setViewId]);

    React.useEffect(() => {
        if (targetsRoxie && wuid) {
            const service = new WorkunitsServiceEx({ baseUrl: "" });
            service.WUAnalyseHotspot({
                Wuid: wuid,
                RootScope: "",
                OptOnlyActive: false,
                OnlyCriticalPath: false,
                IncludeProperties: true,
                IncludeStatistics: true,
                ThresholdPercent: 1.0,
                PropertyOptions: {
                    IncludeName: true,
                    IncludeRawValue: false,
                    IncludeFormatted: true,
                    IncludeMeasure: true,
                    IncludeCreator: false,
                    IncludeCreatorType: false
                }
            }).then(response => {
                setHotspots(response.Activities?.Activity?.map(activity => activity.Id).join(",") ?? "");
            }).catch(err => logger.error(err));
        }
    }, [targetsRoxie, wuid]);

    const pushSelectedMetricsUrl = React.useCallback((parentUrl: string, lsName: string, selectedMetrics: IScope[]) => {
        if (!lsName && selectedMetrics.length) {
            switch (selectedMetrics[0].type) {
                case "global":
                case "workflow":
                case "graph":
                case "subgraph":
                    lsName = selectedMetrics[0].name;
                    break;
                default:
                    lsName = selectedMetrics[0].__lparam.__parentName;
            }
        }
        let selection: string[];
        if (lsName && !selectedMetrics.length) {
            const parts = lsName.split(":");
            if (parts.length) {
                selection = [parts[parts.length - 1]];
            }
        } else {
            selection = selectedMetrics.map(row => row.__lparam?.id ?? row.id);
        }
        pushSelectionUrl(parentUrl, viewId, lsName, selection);
    }, [pushSelectionUrl, viewId]);

    const onHotspot = React.useCallback(() => {
        setSelectedMetricsSource("hotspot");
        pushSelectionUrl(parentUrl, viewId, lineageSelectionScope?.name, selection);
    }, [lineageSelectionScope?.name, parentUrl, pushSelectionUrl, selection, setSelectedMetricsSource, viewId]);

    //  Timeline ---
    const timeline = useConst(() => new WUTimelineNoFetch()
        .maxZoom(Number.MAX_SAFE_INTEGER)
    );
    const [timelineTooltip, setTimelineTooltip] = React.useState<{ scope: IScope; anchor: { left: number; top: number } }>();
    const timelineTooltipTimer = React.useRef<ReturnType<typeof setTimeout> | null>(null);

    const clearTimelineTooltipTimer = React.useCallback(() => {
        if (timelineTooltipTimer.current !== null) {
            clearTimeout(timelineTooltipTimer.current);
            timelineTooltipTimer.current = null;
        }
    }, []);

    const hideTimelineTooltip = React.useCallback((delay = 800) => {
        clearTimelineTooltipTimer();
        timelineTooltipTimer.current = setTimeout(() => setTimelineTooltip(undefined), delay);
    }, [clearTimelineTooltipTimer]);

    React.useEffect(() => {
        if (logicalGraph || !showTimeline || !showTooltips) {
            clearTimelineTooltipTimer();
            setTimelineTooltip(undefined);
        }
    }, [clearTimelineTooltipTimer, logicalGraph, showTimeline, showTooltips]);

    const [scopeFilter, setScopeFilter] = React.useState("");
    const [scopeFilterVersion, setScopeFilterVersion] = React.useState(0);

    React.useEffect(() => {
        timeline
            .hoverCallback((scope, anchor) => {
                if (!showTooltips) return;
                clearTimelineTooltipTimer();
                setTimelineTooltip({ scope, anchor });
            })
            .hoverOutCallback(() => hideTimelineTooltip())
            .on("click", (row, col, sel) => {
                if (sel) {
                    timeline.selection([]);
                    setSelectedMetricsSource("scopesTable");
                    setScopeFilter(`name:${row[7].__hpcc_id}`);
                    setScopeFilterVersion(prev => prev + 1);
                    pushSelectedMetricsUrl(parentUrl, lineageSelectionScope?.name, [row[7]]);
                }
            }, true)
            ;
        return () => {
            timeline.hoverCallback(undefined).hoverOutCallback(undefined);
        };
    }, [clearTimelineTooltipTimer, hideTimelineTooltip, showTooltips, timeline, lineageSelectionScope?.name, parentUrl, pushSelectedMetricsUrl, setSelectedMetricsSource]);

    React.useEffect(() => {
        return () => clearTimelineTooltipTimer();
    }, [clearTimelineTooltipTimer]);

    React.useEffect(() => {
        if (!logicalGraph && showTimeline) {
            timeline
                .scopes(metrics.filter(row => row.id !== GLOBAL_FAKE_ID))
                .height(TIMELINE_FIXEDHEIGHT)
                .lazyRender()
                ;
        }
    }, [logicalGraph, metrics, showTimeline, timeline]);

    //  Scopes Table  ---
    const onChangeScopeFilter = React.useCallback((event: SearchBoxChangeEvent, data: { value: string }) => {
        setScopeFilter(data?.value ?? "");
    }, []);

    const scopesSelectionChanged = React.useCallback((source: SelectedMetricsSource, lsName?: string, selection: IScope[] = []) => {
        setSelectedMetricsSource(source);
        pushSelectedMetricsUrl(parentUrl, lsName, selection);
    }, [parentUrl, pushSelectedMetricsUrl, setSelectedMetricsSource]);

    const scopesTable = useConst(() => new ScopesTable()
        .multiSelect(true)
        .metrics([], view.scopeTypes, view.properties, scopeFilter, matchCase, matchWholeWord, showTimingInSeconds)
        .sortable(true)
    );

    React.useEffect(() => {
        scopesTable
            .on("click", debounce((row, col, sel) => {
                scopesSelectionChanged("scopesTable", lineageSelectionScope?.name, scopesTable.selection());
            }), true)
            ;
    }, [scopesSelectionChanged, lineageSelectionScope?.name, scopesTable]);

    const selectedMetricIds = React.useMemo(() => {
        return selectedMetrics.flatMap(scopeSelectionIds);
    }, [selectedMetrics]);
    const selectedMetricIdsRef = React.useRef(selectedMetricIds);
    selectedMetricIdsRef.current = selectedMetricIds;

    const updateScopesTable = React.useCallback((selectionIds?: string[]) => {
        let selRows: any[] = [];
        if (selectionIds?.length) {
            const selectionIdSet = new Set(selectionIds);
            selRows = scopesTable.data().filter(row => {
                const scope = row[row.length - 1] as IScope;
                return scopeSelectionIds(scope).some(id => selectionIdSet.has(id));
            });
        }
        scopesTable.selectAndReveal(selRows);
    }, [scopesTable]);

    React.useEffect(() => {
        const scopesTableMetrics = includePendingItems ? metrics : metrics.filter(row => {
            return metricGraph?.itemStatus(row) !== "unknown";
        });
        scopesTable
            .metrics(scopesTableMetrics, view.scopeTypes, view.properties, scopeFilter, matchCase, matchWholeWord, showTimingInSeconds)
            .render(() => updateScopesTable(selectedMetricIdsRef.current))
            ;
    }, [includePendingItems, matchCase, matchWholeWord, metricGraph, metrics, scopeFilter, scopesTable, showTimingInSeconds, updateScopesTable, view.properties, view.scopeTypes]);

    React.useEffect(() => {
        const source = selectedMetricsSourceRef.current;
        selectedMetricsSourceRef.current = "";
        if (source !== "scopesTable") {
            updateScopesTable(selectedMetricIds);
        }
    }, [selectedMetricIds, updateScopesTable]);

    React.useEffect(() => {
        scopesTable.columnFormats()[0]?.paletteID(isDark ? "StdDevsDark" : "StdDevs");
        scopesTable.render();
    }, [scopesTable, isDark]);

    //  Props Table  ---
    const crossTabTable = useConst(() => new Table()
        .columns([nlsHPCC.Property, nlsHPCC.Value])
        .columnWidth("auto")
        .sortable(true)
    );

    const updateCrossTabTable = React.useCallback((selection?: IScope[]) => {
        const columns = [];
        const props = [];
        selection?.forEach(item => {
            for (const key in item) {
                if (key.indexOf("__") !== 0 && columns.indexOf(key) < 0) {
                    columns.push(key);
                }
            }
        });
        selection?.forEach(item => {
            const row = [];
            columns.forEach(column => {
                row.push(item[column]);
            });
            props.push(row);
        });
        crossTabTable
            .columns([])
            .columns(columns)
            .data(props)
            .lazyRender()
            ;
    }, [crossTabTable]);

    React.useEffect(() => {
        if (selectedMetrics) {
            updateCrossTabTable(selectedMetrics);
        }
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, [selectedMetrics]);

    const updateViewRef = React.useRef(updateView);
    updateViewRef.current = updateView;

    React.useEffect(() => {

        //  Update layout prior to unmount  ---
        if (dockpanel) {
            return () => {
                updateViewRef.current?.({ layout: dockpanel.getLayout() });
            };
        }
    }, [dockpanel]);

    //  Command Bar  ---
    const buttons = React.useMemo((): ICommandBarItemProps[] => [
        {
            key: "refresh", text: nlsHPCC.Refresh, iconProps: { iconName: "Refresh" },
            onClick: () => {
                refresh();
                timeline
                    .clear()
                    .lazyRender()
                    ;
            }
        },
        {
            key: "hotspot", text: nlsHPCC.Hotspots, hidden: logicalGraph, iconProps: { iconName: "SpeedHigh" },
            disabled: !hotspots, onClick: () => onHotspot()
        },
        { key: "divider_1", itemType: ContextualMenuItemType.Divider },
        {
            key: "views", text: viewId, hidden: logicalGraph, iconProps: { iconName: "View" },
            subMenuProps: {
                items: viewIds.map(v => ({
                    key: v, text: v, onClick: () => {
                        updateView({ layout: dockpanel.getLayout() });
                        setViewId(v);
                        pushSelectionUrl(parentUrl, v, lineageSelectionScope?.name, selection);
                        save();
                    }
                }))
            },
        },
        {
            key: "timeline", text: nlsHPCC.Timeline, canCheck: true, checked: showTimeline, hidden: logicalGraph, iconProps: { iconName: "TimelineProgress" },
            onClick: () => {
                setShowTimeline(!showTimeline);
            }
        },
        {
            key: "showTimingInSeconds", text: nlsHPCC.TimeSeconds, canCheck: true, checked: showTimingInSeconds, iconProps: { iconName: "Clock" },
            onClick: () => {
                setShowTimingInSeconds(!showTimingInSeconds);
            }
        },
        {
            key: "showTooltips", text: nlsHPCC.ShowTooltips, canCheck: true, checked: showTooltips, iconProps: { iconName: "CommentText" },
            onClick: () => {
                setShowTooltips(!showTooltips);
            }
        },
        {
            key: "options", text: nlsHPCC.Options, hidden: logicalGraph, iconProps: { iconName: "Settings" },
            onClick: () => {
                updateView({ layout: dockpanel.getLayout() });
                setShowMetricOptions(true);
            }
        }
    ].filter(item => item.hidden !== true), [dockpanel, hotspots, lineageSelectionScope?.name, logicalGraph, onHotspot, parentUrl, pushSelectionUrl, refresh, selection, save, setShowTimeline, setShowTimingInSeconds, setShowTooltips, setViewId, showTimeline, showTimingInSeconds, showTooltips, timeline, updateView, viewId, viewIds]);

    const formatColumns = React.useMemo((): Utility.ColumnMap => {
        const copyColumns: Utility.ColumnMap = {};
        for (const key in columns) {
            copyColumns[key] = {
                field: key,
                label: key
            };
        }
        return copyColumns;
    }, [columns]);

    const rightButtons = React.useMemo((): ICommandBarItemProps[] => [
        {
            key: "copy", text: nlsHPCC.CopyToClipboard, disabled: !metrics.length || !navigator?.clipboard?.writeText, iconOnly: true, iconProps: { iconName: "Copy" },
            onClick: () => {
                const tsv = Utility.formatAsDelim(formatColumns, metrics, "\t");
                navigator?.clipboard?.writeText(tsv);
            }
        },
        {
            key: "download", text: nlsHPCC.DownloadToCSV, disabled: !metrics.length, iconOnly: true, iconProps: { iconName: "Download" },
            subMenuProps: {
                items: [{
                    key: "downloadCSV",
                    text: nlsHPCC.DownloadToCSV,
                    iconProps: { iconName: "Table" },
                    onClick: () => {
                        const csv = Utility.formatAsDelim(formatColumns, metrics, ",");
                        Utility.downloadCSV(csv, `metrics-${wuid}.csv`);
                    }
                },
                {
                    key: "downloadDOT",
                    text: nlsHPCC.DownloadToDOT,
                    iconProps: { iconName: "Relationship" },
                    onClick: () => {
                        Utility.downloadPlain(dot, `metrics-${wuid}.dot`);
                    }
                }]
            }
        },
    ], [dot, formatColumns, metrics, wuid]);

    const setShowMetricOptionsHook = React.useCallback((show: boolean) => {
        if (!show) {
            pushSelectionUrl(parentUrl, viewId, lineageSelectionScope?.name, selection);
        }
        setShowMetricOptions(show);
    }, [lineageSelectionScope?.name, parentUrl, pushSelectionUrl, selection, viewId]);

    const onLineageSelectionChange = React.useCallback((lsName?: string, replace?: boolean) => {
        pushSelectionUrl(parentUrl, viewId, lsName, selection, replace);
    }, [parentUrl, pushSelectionUrl, selection, viewId]);

    const onSelectionChange = React.useCallback((selection: string[]) => {
        setSelectedMetricsSource("metricGraphWidget");
        pushSelectionUrl(parentUrl, viewId, lineageSelectionScope?.name, selection);
    }, [lineageSelectionScope?.name, parentUrl, pushSelectionUrl, setSelectedMetricsSource, viewId]);

    const onHeatmapActivitySelected = React.useCallback((activityIds: string[]) => {
        setSelectedMetricsSource("heatmap");
        pushSelectionUrl(parentUrl, viewId, lineageSelectionScope?.name, activityIds);
    }, [lineageSelectionScope?.name, parentUrl, pushSelectionUrl, setSelectedMetricsSource, viewId]);

    const onNodeHotspotActivitySelected = React.useCallback((activityIds: string[]) => {
        setSelectedMetricsSource("nodeHotspot");
        pushSelectionUrl(parentUrl, viewId, lineageSelectionScope?.name, activityIds);
    }, [lineageSelectionScope?.name, parentUrl, pushSelectionUrl, setSelectedMetricsSource, viewId]);

    return <HolyGrail
        header={<>
            <CommandBar items={buttons} farItems={rightButtons} />
            <AutosizeHpccJSComponent widget={timeline} fixedHeight={`${TIMELINE_FIXEDHEIGHT + 8}px`} padding={4} hidden={logicalGraph || !showTimeline} />
            {showTooltips && timelineTooltip && <MetricsTooltip
                item={timelineTooltip.scope}
                metricGraph={metricGraph}
                anchor={timelineTooltip.anchor}
                onMouseEnter={clearTimelineTooltipTimer}
                onMouseLeave={() => hideTimelineTooltip(0)}
            />}
        </>}
        main={
            <ErrorBoundary>
                <DockPanel layout={view?.layout} onCreate={setDockpanel}>
                    <DockPanelItem key="scopesTable" title={nlsHPCC.Metrics}>
                        <HolyGrail
                            header={<div style={{ display: "flex", flexDirection: "row", gap: "4px" }}>
                                <ToggleButton appearance="subtle" icon={includePendingItems ? <BranchForkFilled /> : <BranchForkHintRegular />} title={nlsHPCC.IncludePendingItems} checked={includePendingItems} onClick={() => { setIncludePendingItems(!includePendingItems); }} />
                                <div style={{ flexGrow: 1 }}>
                                    <Tooltip content={nlsHPCC.FilterMetricsTooltip} relationship="label">
                                        <SearchBox key={scopeFilterVersion} defaultValue={scopeFilter} onChange={onChangeScopeFilter} placeholder={nlsHPCC.Filter} contentBefore={filterIcon} className={styles.searchBox} />
                                    </Tooltip>
                                </div>
                                <ToggleButton appearance="subtle" icon={matchCase ? <TextCaseTitleFilled /> : <TextCaseTitleRegular />} title={nlsHPCC.MatchCase} checked={matchCase} onClick={() => { setMatchCase(!matchCase); }} />
                                <ToggleButton appearance="subtle" icon={matchWholeWord ? <TextWholeWordFilled /> : <TextWholeWordRegular />} title={nlsHPCC.MatchWholeWord} checked={matchWholeWord} onClick={() => { setMatchWholeWord(!matchWholeWord); }} />
                            </div>}
                            main={<AutosizeHpccJSComponent widget={scopesTable} ></AutosizeHpccJSComponent>}
                        />
                    </DockPanelItem>
                    <DockPanelItem key="metricsHeatmap" title={nlsHPCC.HeatMap} location="tab-after" relativeTo="scopesTable">
                        <MetricsHeatmap
                            scopes={metrics}
                            columns={columns}
                            preferredViewProperties={view.properties}
                            selectedActivityIds={selection ?? []}
                            showTooltips={showTooltips}
                            metricGraph={metricGraph}
                            onActivitySelected={onHeatmapActivitySelected}
                        />
                    </DockPanelItem>
                    <DockPanelItem key="metricsSql" title={nlsHPCC.MetricsSQL} location="tab-after" relativeTo="metricsHeatmap">
                        <MetricsSQL wuid={wuid} defaultSql={view.sql} scopes={metrics} onSelectionChanged={selection => scopesSelectionChanged("scopesSqlTable", lineageSelectionScope?.name, selection)}></MetricsSQL>
                    </DockPanelItem>
                    <DockPanelItem key="metricGraph" title={nlsHPCC.Graph} location="split-right" relativeTo="scopesTable" >
                        <MetricsGraph
                            metrics={metrics}
                            metricGraphData={metricGraphData}
                            selection={selection?.filter(id => id !== GLOBAL_FAKE_ID)}
                            selectedMetricsSource={selectedMetricsSource}
                            showTooltips={showTooltips}
                            status={status}
                            onLineageSelectionChange={onLineageSelectionChange}
                            onSelectionChange={onSelectionChange}>
                        </MetricsGraph>
                    </DockPanelItem>
                    <DockPanelItem key="nodeHotspot" title={nlsHPCC.NodeHotspot} location="tab-after" relativeTo="metricGraph">
                        <MetricsNodeHotspot
                            scopes={metrics}
                            columns={columns}
                            preferredViewProperties={view.properties}
                            selectedActivityIds={selection ?? []}
                            showTooltips={showTooltips}
                            metricGraph={metricGraph}
                            onActivitySelected={onNodeHotspotActivitySelected}
                        />
                    </DockPanelItem>
                    <DockPanelItem key="propsTable" title={nlsHPCC.Properties} location="split-bottom" relativeTo="scopesTable" >
                        <MetricsPropertiesTables wuid={wuid} querySet={querySet} queryId={queryId} scopesTableColumns={scopesTable.columns()} scopes={selectedMetrics} metricGraph={metricGraph}></MetricsPropertiesTables>
                    </DockPanelItem>
                    <DockPanelItem key="propsTable2" title={nlsHPCC.CrossTab} location="tab-after" relativeTo="propsTable" >
                        <AutosizeHpccJSComponent widget={crossTabTable}></AutosizeHpccJSComponent>
                    </DockPanelItem>
                </DockPanel>
                <MetricsOptions show={showMetricOptions} setShow={setShowMetricOptionsHook} logicalGraph={logicalGraph} />
            </ErrorBoundary >
        }
    />;
};
