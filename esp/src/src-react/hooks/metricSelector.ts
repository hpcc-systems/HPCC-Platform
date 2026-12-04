import * as React from "react";
import { IScope, splitMetric } from "@hpcc-js/comms";

export interface MetricColumn {
    Measure?: unknown;
    measure?: unknown;
}

export interface MetricChoice {
    key: string;
    value: string;
    label: string;
    hitCount: number;
}

export interface MetricSelectorOptions {
    preferredMetrics?: string[];
    //  Restrict the choices to metrics which carry per node distribution data (a `NodeMax<label>` sibling)
    requireDistribution?: boolean;
    //  Show one primary metric type, without separate Avg, Min and Max choices
    metricTypesOnly?: boolean;
}

export interface MetricSelectorResult {
    activities: IScope[];
    metrics: MetricChoice[];
    selectedMetric: string;
    setSelectedMetric: (metric: string) => void;
    selectedMetricLabel: string;
}

const NUMERIC_MEASURES = ["s", "ns", "sz", "cnt", "cost", "node", "skw", "cpu", "ppm", "cy", "en"];
const LEGACY_METRIC_CANDIDATES = ["TimeMaxLocalExecute", "TimeLocalExecute"];
const NON_METRIC_COLUMNS = new Set(["Kind"]);

export function normalizeMetricValue(value: unknown): number | undefined {
    if (value === null || value === undefined || (typeof value === "string" && value.trim() === "")) {
        return undefined;
    }
    const normalized = Number(value);
    return Number.isFinite(normalized) ? normalized : undefined;
}

//  `TimeMaxLocalExecute` and `TimeLocalExecute` both group under `TimeLocalExecute`
export function metricGroupKey(metric: string): string {
    const { measure, label } = splitMetric(metric);
    return `${measure}${label}`;
}

export function metricNodeMaxKey(metric: string): string {
    return `NodeMax${splitMetric(metric).label}`;
}

export function isActivitySelected(activity: { id?: string, scopeName?: string }, selectedIds: readonly string[]): boolean {
    if (selectedIds.includes(activity.id ?? "") || selectedIds.includes(activity.scopeName ?? "")) {
        return true;
    }
    return activity.scopeName?.split(":").some(scopePart => selectedIds.includes(scopePart)) ?? false;
}

export function buildMetricChoices(activities: IScope[], columns: Record<string, MetricColumn>): MetricChoice[] {
    if (!columns || typeof columns !== "object") return [];

    const choices: MetricChoice[] = [];
    const columnIds = new Set(Object.keys(columns));
    activities.forEach(activity => {
        Object.keys(activity).forEach(key => {
            if (!key.startsWith("__") && !NON_METRIC_COLUMNS.has(key)) {
                columnIds.add(key);
            }
        });
    });

    for (const colId of columnIds) {
        if (NON_METRIC_COLUMNS.has(colId)) continue;
        const col = columns[colId];

        //  Prefer the server's measure metadata, but tolerate it being absent on initial load.
        const measureValue = col?.Measure ?? col?.measure;
        const measure = typeof measureValue === "string" ? measureValue : "";
        const hitCount = activities.reduce((count, activity) =>
            normalizeMetricValue(activity[colId]) !== undefined ? count + 1 : count, 0);
        if (hitCount === 0 || (measure && !NUMERIC_MEASURES.includes(measure))) continue;

        choices.push({
            key: colId,
            value: colId,
            label: `${colId} (${hitCount})`,
            hitCount,
        });
    }

    return choices.sort((l, r) => r.hitCount - l.hitCount || l.label.localeCompare(r.label));
}

export function determineInitialMetric(choices: MetricChoice[], preferredMetrics: readonly string[]): string {
    if (choices.length === 0) return "";

    for (const prop of preferredMetrics) {
        if (choices.some(c => c.key === prop)) {
            return prop;
        }
    }

    for (const candidate of LEGACY_METRIC_CANDIDATES) {
        if (choices.some(c => c.key === candidate)) {
            return candidate;
        }
    }

    return choices[0]?.key ?? "";
}

function metricTypeChoices(choices: MetricChoice[]): MetricChoice[] {
    const grouped = new Map<string, MetricChoice & { rank: number }>();
    choices.forEach(choice => {
        const { measure, ext, label } = splitMetric(choice.key);
        if (!measure) return;
        const type = `${measure}${label}`;
        const rank = ext === "Max" ? 2 : ext === "" ? 1 : 0;
        const previous = grouped.get(type);
        if (!previous || rank > previous.rank || rank === previous.rank && choice.hitCount > previous.hitCount) {
            grouped.set(type, {
                ...choice,
                label: `${type} (${choice.hitCount})`,
                rank
            });
        }
    });
    return Array.from(grouped.values(), ({ rank: _rank, ...choice }) => choice)
        .sort((l, r) => r.hitCount - l.hitCount || l.label.localeCompare(r.label));
}

export function useMetricSelector(scopes: IScope[], columns: Record<string, MetricColumn>, options: MetricSelectorOptions = {}): MetricSelectorResult {
    const { preferredMetrics = [], requireDistribution = false, metricTypesOnly = false } = options;
    const preferredKey = preferredMetrics.join("\t");

    const activities = React.useMemo(() => scopes.filter(scope => scope.type === "activity"), [scopes]);

    const metrics = React.useMemo(() => {
        const choices = buildMetricChoices(activities, columns);
        const distributedChoices = !requireDistribution ? choices : choices.filter(choice => {
            const groupKey = metricGroupKey(choice.key);
            const nodeMaxKey = metricNodeMaxKey(choice.key);
            return activities.some(activity => {
                const grouped = activity.__groupedProps?.[groupKey];
                return grouped !== undefined && normalizeMetricValue(activity[nodeMaxKey] ?? grouped.NodeMax) !== undefined;
            });
        });
        return metricTypesOnly ? metricTypeChoices(distributedChoices) : distributedChoices;
    }, [activities, columns, metricTypesOnly, requireDistribution]);

    const [selectedMetric, setSelectedMetric] = React.useState<string>("");

    React.useEffect(() => {
        const preferred = preferredKey ? preferredKey.split("\t") : [];
        setSelectedMetric(prev => prev && metrics.some(metric => metric.key === prev) ? prev : determineInitialMetric(metrics, preferred));
    }, [metrics, preferredKey]);

    const selectedMetricLabel = metrics.find(metric => metric.key === selectedMetric)?.label ?? selectedMetric;

    return { activities, metrics, selectedMetric, setSelectedMetric, selectedMetricLabel };
}
