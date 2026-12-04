import * as React from "react";
import { makeStyles, tokens } from "@fluentui/react-components";
import { scaleLinear } from "d3-scale";
import { Palette } from "@hpcc-js/common";
import { IScope } from "@hpcc-js/comms";
import nlsHPCC from "src/nlsHPCC";
import { useUserTheme } from "../hooks/theme";
import { isActivitySelected, MetricColumn, metricGroupKey, metricNodeMaxKey, normalizeMetricValue, useMetricSelector } from "../hooks/metricSelector";
import { MetricGraph } from "../util/metricGraph";
import { SizeMe, Size } from "../layouts/SizeMe";
import { CommandBar, ICommandBarItemProps } from "./CommandBarV9";
import { MetricsTooltip } from "./MetricsGraphTooltip";
import { useMetricSelectorCommandBarItems } from "./MetricSelector";
import { STDDEVS_PALETTE, STDDEVS_PALETTE_DARK } from "./MetricsPropertiesTables";

const BANDS = 3;
//  `StdDevs` is an absolute sigma count - clamp the full scale so a single extreme outlier cannot flatten the rest
const MAX_STD_DEVS = 6;
//  Bar height is linear across the full scale; the bands only drive colour
const SIGMA_PER_BAND = MAX_STD_DEVS / BANDS;
const NODE_LABEL_X = 4;
const AXIS_HEIGHT = 28;
//  Clusters can run to hundreds of nodes, so rows keep a usable height and the plot scrolls instead
const MIN_ROW_HEIGHT = 16;
//  Node labels and row rules only fit once rows are tall enough to read
const MIN_LABELLED_ROW_HEIGHT = 11;
const SCROLLBAR_ALLOWANCE = 16;
const MIN_SPAN_MS = 1;
const INPUT_START_OFFSET_MS = 1;
//  Thor only reports the distributed form, where `Max` is the duration on the very node this chart plots
const LOCAL_EXECUTE_METRICS = ["TimeLocalExecute", "TimeMaxLocalExecute"];
//  When every worker reports the same duration Thor emits only the average, which then equals the max
const DURATION_METRICS = [...LOCAL_EXECUTE_METRICS, "TimeAvgLocalExecute"];

const useStyles = makeStyles({
    root: {
        display: "flex",
        flexDirection: "column",
        height: "100%",
        width: "100%",
    },
    content: {
        flex: 1,
        overflow: "hidden",
        position: "relative",
    },
    plot: {
        display: "flex",
        flexDirection: "column",
        height: "100%",
        width: "100%",
    },
    scroll: {
        flex: 1,
        overflowY: "auto",
        overflowX: "hidden",
        cursor: "grab",
        touchAction: "pan-y",
        "&:active": {
            cursor: "grabbing",
        },
    },
    axis: {
        boxSizing: "border-box",
        flexShrink: 0,
        height: `${AXIS_HEIGHT}px`,
        width: "100%",
        borderBottom: `1px solid ${tokens.colorNeutralStroke2}`,
    },
    chart: {
        display: "block",
    },
    spike: {
        cursor: "pointer",
        "&:focus": {
            outlineStyle: "none",
        },
        "&:focus-visible": {
            stroke: tokens.colorBrandStroke1,
            strokeWidth: "2px",
        },
    },
    emptyState: {
        display: "flex",
        alignItems: "center",
        justifyContent: "center",
        height: "100%",
        fontSize: "14px",
        color: tokens.colorNeutralForeground2,
    },
});

//  "ts" measures normalise to ISO strings, everything else stays raw
function timestampMs(raw: unknown): number | undefined {
    if (raw === undefined || raw === null || raw === "") return undefined;
    const ms = typeof raw === "number" ? raw / 1000 : Date.parse(String(raw));
    return Number.isFinite(ms) ? ms : undefined;
}

export function activityStartTime(scope: IScope): number | undefined {
    return timestampMs(scope.WhenFirstRow);
}

function activityDurationMs(scope: IScope, columns: Record<string, MetricColumn>): number | undefined {
    const grouped = scope.__groupedProps?.TimeLocalExecute;
    for (const key of DURATION_METRICS) {
        const duration = normalizeMetricValue(scope[key]);
        if (duration !== undefined) {
            const measure = columns[key]?.Measure ?? columns[key]?.measure;
            return duration * (measure === "s" ? 1000 : 1e-6);
        }
    }
    const duration = normalizeMetricValue(grouped?.Max ?? grouped?.Value ?? grouped?.Avg);
    if (duration === undefined) return undefined;
    const measure = columns.TimeLocalExecute?.Measure ?? columns.TimeLocalExecute?.measure;
    return duration * (measure === "s" ? 1000 : 1e-6);
}

interface TimeWindow {
    start: number;
    end: number;
}

function clampWindow(start: number, span: number, minTime: number, maxTime: number): TimeWindow {
    const clampedSpan = Math.min(Math.max(span, MIN_SPAN_MS), maxTime - minTime);
    const clampedStart = Math.min(Math.max(start, minTime), maxTime - clampedSpan);
    return { start: clampedStart, end: clampedStart + clampedSpan };
}

interface Spike {
    activity: IScope;
    id: string;
    scopeName: string;
    label: string;
    node: number;
    startTime: number;
    endTime: number;
    stdDevs: number;
    formattedValue: string;
}

export interface MetricsNodeHotspotProps {
    scopes: IScope[];
    columns: Record<string, MetricColumn>;
    preferredViewProperties?: string[];
    selectedActivityIds?: string[];
    showTooltips?: boolean;
    metricGraph?: MetricGraph;
    onActivitySelected?: (ids: string[]) => void;
}

export const MetricsNodeHotspot: React.FunctionComponent<MetricsNodeHotspotProps> = ({
    scopes,
    columns,
    preferredViewProperties = [],
    selectedActivityIds = [],
    showTooltips = true,
    metricGraph,
    onActivitySelected = () => { },
}) => {
    const styles = useStyles();
    const { themeV9, isDark } = useUserTheme();
    const [tooltip, setTooltip] = React.useState<{ x: number, y: number, activity: IScope } | null>(null);

    const preferredMetrics = React.useMemo(() => [...LOCAL_EXECUTE_METRICS, ...preferredViewProperties], [preferredViewProperties]);
    const { activities, metrics, selectedMetric, setSelectedMetric, selectedMetricLabel } = useMetricSelector(scopes, columns, { preferredMetrics, requireDistribution: true, metricTypesOnly: true });
    const commandBarItems = useMetricSelectorCommandBarItems({ metrics, selectedMetric, selectedMetricLabel, setSelectedMetric });

    const activityStartTimes = React.useMemo(() => {
        const activityByName = new Map(activities.map(activity => [activity.name, activity]));
        const resolved = new Map<string, number | undefined>();
        const resolving = new Set<string>();

        const resolveStart = (activity: IScope): number | undefined => {
            if (resolved.has(activity.name)) return resolved.get(activity.name);
            const ownStart = activityStartTime(activity);
            if (ownStart !== undefined) {
                resolved.set(activity.name, ownStart);
                return ownStart;
            }
            if (!metricGraph || resolving.has(activity.name)) return undefined;

            resolving.add(activity.name);
            const inputStart = metricGraph.inActivities(activity)
                .map(input => activityByName.get(input.name) ?? input)
                .map(resolveStart)
                .find(start => start !== undefined);
            resolving.delete(activity.name);

            const fallbackStart = inputStart === undefined ? undefined : inputStart + INPUT_START_OFFSET_MS;
            resolved.set(activity.name, fallbackStart);
            return fallbackStart;
        };

        activities.forEach(resolveStart);
        return resolved;
    }, [activities, metricGraph]);

    const hideTimerRef = React.useRef<ReturnType<typeof setTimeout> | null>(null);

    const clearHideTimer = React.useCallback(() => {
        if (hideTimerRef.current !== null) {
            clearTimeout(hideTimerRef.current);
            hideTimerRef.current = null;
        }
    }, []);

    const scheduleHide = React.useCallback((delay = 800) => {
        clearHideTimer();
        hideTimerRef.current = setTimeout(() => setTooltip(null), delay);
    }, [clearHideTimer]);

    React.useEffect(() => () => { clearHideTimer(); }, [clearHideTimer]);
    React.useEffect(() => {
        if (!showTooltips) setTooltip(null);
    }, [showTooltips]);

    const showTooltip = React.useCallback((event: React.MouseEvent<SVGElement>, activity: IScope) => {
        if (!showTooltips) return;
        setTooltip({ x: event.clientX, y: event.clientY, activity });
    }, [showTooltips]);

    //  Each activity spans its local execution window on the node which recorded the max value  ---
    const spikes = React.useMemo((): Spike[] => {
        if (!selectedMetric) return [];
        const groupKey = metricGroupKey(selectedMetric);
        const nodeMaxKey = metricNodeMaxKey(selectedMetric);
        const retVal: Spike[] = [];
        activities.forEach(activity => {
            const grouped = activity.__groupedProps?.[groupKey];
            const node = normalizeMetricValue(activity[nodeMaxKey] ?? grouped?.NodeMax);
            const startTime = activityStartTimes.get(activity.name);
            const duration = activityDurationMs(activity, columns);
            if (node === undefined || startTime === undefined || duration === undefined) return;
            retVal.push({
                activity,
                id: activity.id ?? activity.name,
                scopeName: activity.name,
                label: activity.Label || activity.id || activity.name || "",
                node,
                startTime,
                endTime: startTime + duration,
                stdDevs: normalizeMetricValue(grouped?.StdDevs) ?? 0,
                formattedValue: activity.__formattedProps?.[selectedMetric]?.toString() ?? String(activity[selectedMetric] ?? nlsHPCC.NotAvailable)
            });
        });
        return retVal;
    }, [activities, activityStartTimes, columns, selectedMetric]);

    const { nodes, minNode, minTime, maxTime } = React.useMemo(() => {
        if (spikes.length === 0) {
            return { nodes: [] as number[], minNode: 0, minTime: 0, maxTime: 0 };
        }
        const minNode = spikes.reduce((acc, spike) => Math.min(acc, spike.node), Number.POSITIVE_INFINITY);
        const maxNode = spikes.reduce((acc, spike) => Math.max(acc, spike.node), Number.NEGATIVE_INFINITY);
        const nodes: number[] = [];
        for (let node = minNode; node <= maxNode; ++node) {
            nodes.push(node);
        }
        return {
            nodes,
            minNode,
            minTime: spikes.reduce((acc, spike) => Math.min(acc, spike.startTime), Number.POSITIVE_INFINITY),
            maxTime: spikes.reduce((acc, spike) => Math.max(acc, spike.endTime), Number.NEGATIVE_INFINITY)
        };
    }, [spikes]);

    const bandColors = React.useMemo(() => {
        //  The lower half of the ramp is near background coloured (it doubles as a table cell fill), so sample the top half
        const palette = Palette.rainbow(isDark ? STDDEVS_PALETTE_DARK : STDDEVS_PALETTE);
        return Array.from({ length: BANDS }, (_, band) => palette(0.5 + 0.5 * band / BANDS, 0, 1));
    }, [isDark]);

    //  Spikes are drawn smallest first so the largest (and any selected) render on top  ---
    const orderedSpikes = React.useMemo(() => {
        return [...spikes].sort((l, r) => {
            const lSelected = isActivitySelected(l, selectedActivityIds) ? 1 : 0;
            const rSelected = isActivitySelected(r, selectedActivityIds) ? 1 : 0;
            return lSelected - rSelected || l.stdDevs - r.stdDevs;
        });
    }, [spikes, selectedActivityIds]);

    //  Zoom / pan  ---
    const [scrollEl, setScrollEl] = React.useState<HTMLDivElement | null>(null);
    const [timeWindow, setTimeWindow] = React.useState<TimeWindow | null>(null);
    //  Latest layout, so the native wheel listener and drag handlers do not need to be rebound
    const viewRef = React.useRef({ plotLeft: 0, plotWidth: 1, minTime: 0, maxTime: 1, viewStart: 0, viewEnd: 1 });
    const dragRef = React.useRef<{ x: number, start: number, end: number, moved: boolean } | null>(null);
    const draggedRef = React.useRef(false);

    const toolbarItems = React.useMemo((): ICommandBarItemProps[] => [...commandBarItems,
    {
        key: "resetTimeWindow",
        text: nlsHPCC.Reset,
        iconProps: { iconName: "Reset" },
        onClick: () => setTimeWindow(null)
    }
    ], [commandBarItems]);

    React.useEffect(() => { setTimeWindow(null); }, [minTime, maxTime]);

    React.useEffect(() => {
        if (!scrollEl) return;
        const onWheel = (event: WheelEvent) => {
            const { plotLeft, plotWidth, minTime, maxTime } = viewRef.current;
            if (maxTime <= minTime) return;
            event.preventDefault();
            const fraction = Math.min(Math.max((event.clientX - scrollEl.getBoundingClientRect().left - plotLeft) / plotWidth, 0), 1);
            setTimeWindow(prev => {
                const start = prev?.start ?? minTime;
                const span = (prev?.end ?? maxTime) - start;
                const anchor = start + fraction * span;
                const nextSpan = span * Math.pow(2, event.deltaY / 500);
                return clampWindow(anchor - fraction * nextSpan, nextSpan, minTime, maxTime);
            });
        };
        scrollEl.addEventListener("wheel", onWheel, { passive: false });
        return () => scrollEl.removeEventListener("wheel", onWheel);
    }, [scrollEl]);

    const onPointerDown = React.useCallback((event: React.PointerEvent<HTMLDivElement>) => {
        const { viewStart, viewEnd } = viewRef.current;
        draggedRef.current = false;
        dragRef.current = { x: event.clientX, start: viewStart, end: viewEnd, moved: false };
    }, []);

    const onPointerMove = React.useCallback((event: React.PointerEvent<HTMLDivElement>) => {
        const drag = dragRef.current;
        if (!drag) return;
        if (event.buttons === 0) {
            //  The button was released outside the plot before capture began, so no pointerup arrived
            dragRef.current = null;
            return;
        }
        const dx = event.clientX - drag.x;
        if (!drag.moved && Math.abs(dx) <= 3) return;
        if (!drag.moved) {
            drag.moved = true;
            event.currentTarget.setPointerCapture(event.pointerId);
        }
        const { plotWidth, minTime, maxTime } = viewRef.current;
        const span = drag.end - drag.start;
        setTimeWindow(clampWindow(drag.start - dx * span / plotWidth, span, minTime, maxTime));
    }, []);

    const onPointerUp = React.useCallback((event: React.PointerEvent<HTMLDivElement>) => {
        if (event.currentTarget.hasPointerCapture(event.pointerId)) {
            event.currentTarget.releasePointerCapture(event.pointerId);
        }
        draggedRef.current = dragRef.current?.moved === true;
        dragRef.current = null;
    }, []);

    const activateSpike = React.useCallback((id: string) => {
        if (draggedRef.current) {
            draggedRef.current = false;
            return;
        }
        onActivitySelected([id]);
    }, [onActivitySelected]);

    const render = React.useCallback((size: Size) => {
        const availableHeight = Math.max(1, size.height - AXIS_HEIGHT);
        const needsScroll = nodes.length * MIN_ROW_HEIGHT > availableHeight;
        const plotHeight = needsScroll ? nodes.length * MIN_ROW_HEIGHT : availableHeight;
        const rowHeight = plotHeight / nodes.length;
        const plotLeft = 0;
        const plotWidth = Math.max(1, size.width - (needsScroll ? SCROLLBAR_ALLOWANCE : 0));
        const viewStart = timeWindow?.start ?? minTime;
        const viewEnd = timeWindow?.end ?? (maxTime > minTime ? maxTime : minTime + 1);
        viewRef.current = { plotLeft, plotWidth, minTime, maxTime, viewStart, viewEnd };

        //  Numeric scale: `Date` would truncate sub-millisecond activity extents
        const xScale = scaleLinear()
            .domain([viewStart, viewEnd])
            .range([plotLeft, plotLeft + plotWidth]);

        const tickCount = Math.max(2, Math.min(8, Math.floor(plotWidth / 110)));
        const timeTicks = Array.from({ length: tickCount }, (_, idx) => viewStart + (viewEnd - viewStart) * idx / (tickCount - 1));
        const viewSpan = viewEnd - viewStart;
        const tickInterval = viewSpan / (tickCount - 1);

        return <div className={styles.plot}>
            <svg className={styles.axis}>
                {timeTicks.map((tick, idx) => {
                    const x = xScale(tick);
                    return <g key={tick}>
                        <line x1={x} x2={x} y1={AXIS_HEIGHT - 5} y2={AXIS_HEIGHT} stroke={themeV9.colorNeutralStroke1} />
                        <text
                            x={x}
                            y={AXIS_HEIGHT - 9}
                            textAnchor={idx === 0 ? "start" : idx === timeTicks.length - 1 ? "end" : "middle"}
                            fontSize="10"
                            fill={themeV9.colorNeutralForeground3}
                            pointerEvents="none"
                        >
                            {viewSpan < 1000
                                ? `${(tick - viewStart).toFixed(tickInterval < 1 ? 3 : tickInterval < 10 ? 2 : tickInterval < 100 ? 1 : 0)}ms`
                                : new Date(tick).toLocaleTimeString([], {
                                    hour: "numeric",
                                    minute: "2-digit",
                                    second: viewSpan < 3600000 ? "2-digit" : undefined,
                                    fractionalSecondDigits: tickInterval < 1000 ? 3 : undefined
                                })}
                        </text>
                    </g>;
                })}
            </svg>
            <div
                ref={setScrollEl}
                className={styles.scroll}
                onPointerDown={onPointerDown}
                onPointerMove={onPointerMove}
                onPointerUp={onPointerUp}
                onPointerCancel={onPointerUp}
                onDoubleClick={() => setTimeWindow(null)}
            >
                <svg className={styles.chart} width={size.width - (needsScroll ? SCROLLBAR_ALLOWANCE : 0)} height={plotHeight} role="img" aria-label={nlsHPCC.NodeHotspot}>
                    {rowHeight >= MIN_LABELLED_ROW_HEIGHT && nodes.map((node, idx) => <line
                        key={`rule-${node}`}
                        x1={plotLeft}
                        x2={plotLeft + plotWidth}
                        y1={(idx + 1) * rowHeight}
                        y2={(idx + 1) * rowHeight}
                        stroke={themeV9.colorNeutralStroke2}
                    />)}
                    {orderedSpikes.map(spike => {
                        if (spike.endTime < viewStart || spike.startTime > viewEnd) return null;
                        const rowIdx = spike.node - minNode;
                        const rowTop = rowIdx * rowHeight;
                        const rowBottom = rowTop + rowHeight;
                        const left = Math.max(plotLeft, xScale(spike.startTime));
                        const right = Math.min(plotLeft + plotWidth, xScale(spike.endTime));
                        const peak = left + (right - left) / 2;
                        const selected = isActivitySelected(spike, selectedActivityIds);
                        const ariaLabel = `${nlsHPCC.Node} ${spike.node} - ${spike.label}: ${spike.formattedValue}`;
                        const height = Math.max(rowHeight * 0.16, Math.min(spike.stdDevs / MAX_STD_DEVS, 1) * rowHeight * 0.9);
                        const band = Math.min(Math.floor(spike.stdDevs / SIGMA_PER_BAND), BANDS - 1);
                        const width = right - left;
                        const peakY = rowBottom - height;
                        const ridgePath = `M ${left} ${rowBottom} C ${left + width * 0.18} ${rowBottom} ${left + width * 0.33} ${peakY} ${peak} ${peakY} C ${left + width * 0.67} ${peakY} ${left + width * 0.82} ${rowBottom} ${right} ${rowBottom} Z`;

                        return <g key={`spike-${spike.scopeName}`}>
                            <path
                                className={styles.spike}
                                d={ridgePath}
                                fill={bandColors[band]}
                                opacity={selected ? 0.78 : 0.42}
                                stroke={selected ? themeV9.colorStatusWarningBorder2 : "none"}
                                strokeWidth={selected ? 2 : 0}
                                tabIndex={0}
                                role="button"
                                aria-label={ariaLabel}
                                onMouseEnter={event => { clearHideTimer(); showTooltip(event, spike.activity); }}
                                onMouseLeave={() => scheduleHide()}
                                onClick={() => activateSpike(spike.id)}
                                onKeyDown={event => {
                                    if (event.key === "Enter" || event.key === " ") {
                                        event.preventDefault();
                                        onActivitySelected([spike.id]);
                                    }
                                }}
                            />
                        </g>;
                    })}
                    {rowHeight >= MIN_LABELLED_ROW_HEIGHT && nodes.map((node, idx) => <text
                        key={`label-${node}`}
                        x={NODE_LABEL_X}
                        y={(idx + 1) * rowHeight - 4}
                        textAnchor="start"
                        dominantBaseline="middle"
                        fontSize="10"
                        fontWeight="600"
                        fill={themeV9.colorNeutralForeground3}
                        pointerEvents="none"
                    >
                        {node}
                    </text>)}
                </svg>
            </div>
        </div>;
    }, [activateSpike, bandColors, clearHideTimer, maxTime, minNode, minTime, nodes, onActivitySelected, onPointerDown, onPointerMove, onPointerUp, orderedSpikes, scheduleHide, selectedActivityIds, showTooltip, styles.axis, styles.chart, styles.plot, styles.scroll, styles.spike, themeV9, timeWindow]);

    if (metrics.length === 0 || spikes.length === 0) {
        return <div className={styles.root}>
            <CommandBar items={toolbarItems} />
            <div className={styles.emptyState}>
                {activities.length === 0 ? nlsHPCC.NoActivities : nlsHPCC.NoNumericMetrics}
            </div>
        </div>;
    }

    return <div className={styles.root}>
        <CommandBar items={toolbarItems} />
        <div className={styles.content}>
            <SizeMe>
                {({ size }) => render(size)}
            </SizeMe>
            {showTooltips && tooltip && <MetricsTooltip
                item={tooltip.activity}
                metricGraph={metricGraph}
                anchor={{ left: tooltip.x, top: tooltip.y }}
                onMouseEnter={clearHideTimer}
                onMouseLeave={() => scheduleHide(0)}
            />}
        </div>
    </div>;
};
