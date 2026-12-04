import * as React from "react";
import { Dropdown, Field, Option, makeStyles } from "@fluentui/react-components";
import { MetricChoice } from "../hooks/metricSelector";
import { ICommandBarItemProps } from "./CommandBarV9";

const useStyles = makeStyles({
    field: {
        width: "300px",
        maxWidth: "100%",
        minWidth: "0",
    },
    dropdown: {
        width: "100%",
    },
});

export interface MetricSelectorProps {
    metrics: MetricChoice[];
    selectedMetric: string;
    selectedMetricLabel: string;
    setSelectedMetric: (metric: string) => void;
}

export const MetricSelector: React.FunctionComponent<MetricSelectorProps> = ({
    metrics,
    selectedMetric,
    selectedMetricLabel,
    setSelectedMetric
}) => {
    const styles = useStyles();

    return <Field className={styles.field}>
        <Dropdown
            className={styles.dropdown}
            value={selectedMetricLabel}
            selectedOptions={selectedMetric ? [selectedMetric] : []}
            onOptionSelect={(_event, data) => {
                setSelectedMetric(data.optionValue ?? "");
            }}
        >
            {metrics.map(metric => <Option key={metric.key} value={metric.value}>
                {metric.label}
            </Option>)}
        </Dropdown>
    </Field>;
};

export function useMetricSelectorCommandBarItems({ metrics, selectedMetric, selectedMetricLabel, setSelectedMetric }: MetricSelectorProps): ICommandBarItemProps[] {
    return React.useMemo((): ICommandBarItemProps[] => [{
        key: "metric",
        onRender: () => <MetricSelector
            metrics={metrics}
            selectedMetric={selectedMetric}
            selectedMetricLabel={selectedMetricLabel}
            setSelectedMetric={setSelectedMetric}
        />
    }], [metrics, selectedMetric, selectedMetricLabel, setSelectedMetric]);
}
