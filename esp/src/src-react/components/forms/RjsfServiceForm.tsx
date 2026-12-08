import * as React from "react";
import { createPortal } from "react-dom";
import { Button, Checkbox, Label, Link, MessageBar, MessageBarActions, MessageBarBody, MessageBarTitle, Spinner, Subtitle2, Table, TableBody, TableCell, TableHeader, TableHeaderCell, TableRow, Text, Title3, makeStyles, tokens } from "@fluentui/react-components";
import { getDefaultRegistry } from "@rjsf/core";
import type { IChangeEvent } from "@rjsf/core";
import Form, { Widgets } from "@rjsf/fluentui-rc";
import { buttonId, canExpand, createSchemaUtils, descriptionId, getTemplate, getUiOptions, titleId } from "@rjsf/utils";
import type { ArrayFieldItemTemplateProps, ArrayFieldTemplateProps, FieldPathList, FieldProps, ObjectFieldTemplateProps, RJSFSchema, TitleFieldProps, ValidatorType, WidgetProps } from "@rjsf/utils";
import validator from "@rjsf/validator-ajv8";
import { scopedLogger } from "@hpcc-js/util";
import nlsHPCC from "src/nlsHPCC";
import { buildRestRequest, buildSoapRequest, buildSubmitRequest, coerceToSchema, fetchRjsfEnvelope, findDatasets, findExceptions, findXmlExceptions, formatXml, joinUrl, parseDottedParams, parseRequestEditor, prepareRjsfData, rehydrateDataUrls, rjsfOptionsFromUrl, RjsfEnvelope, RjsfFetchError, stripDefaults, submitRjsfForm, submitSoapForm } from "../../comms/rjsf";
import type { RjsfTab } from "../../comms/rjsf";
import { SourceEditor } from "../SourceEditor";
import { OverflowTabList } from "../controls/TabbedPanes/OverflowTabList";

export { espEnvelopeUrl } from "../../comms/rjsf";

const logger = scopedLogger("src-react/components/forms/RjsfServiceForm.tsx");

const useStyles = makeStyles({
    root: {
        display: "flex",
        flexDirection: "column",
        gap: tokens.spacingVerticalS,
        padding: tokens.spacingHorizontalXS,
        height: "100%",
        boxSizing: "border-box",
        overflow: "hidden",
        "& form, & .rjsf": {
            width: "100%"
        },
        "& .fui-Label": {
            fontSize: tokens.fontSizeBase200,
            lineHeight: tokens.lineHeightBase200,
            paddingTop: "4px",
            paddingBottom: "0",
            marginBottom: "0",
            overflowWrap: "anywhere"
        },
        "& .fui-Input, & .fui-Dropdown": {
            minHeight: "24px",
            minWidth: "0",
            fontSize: tokens.fontSizeBase200
        },
        "& .rjsf-field-string > .fui-Field, & .rjsf-field-integer > .fui-Field, & .rjsf-field-number > .fui-Field": {
            display: "grid",
            gridTemplateColumns: "minmax(100px, 160px) minmax(0, 1fr)",
            columnGap: "8px",
            alignItems: "start"
        },
        "& .rjsf-field-string > .fui-Field > .fui-Field, & .rjsf-field-integer > .fui-Field > .fui-Field, & .rjsf-field-number > .fui-Field > .fui-Field": {
            display: "contents"
        },
        "& .rjsf-field-string > .fui-Field > div:has(input[type=file])": {
            display: "contents",
            "& > .file-info": {
                gridColumn: "2",
                margin: "0"
            }
        },
        "& .fui-Input, & .fui-Dropdown, & .fui-Textarea": {
            gridColumn: "2",
            width: "100%",
            boxSizing: "border-box"
        },
        "& h5": {
            fontSize: tokens.fontSizeBase300,
            lineHeight: tokens.lineHeightBase300
        },
        "& .fui-Dropdown__button": {
            paddingTop: "2px",
            paddingBottom: "2px",
            fontSize: tokens.fontSizeBase200,
            whiteSpace: "nowrap",
            overflow: "hidden",
            textOverflow: "ellipsis",
            gridTemplateColumns: "minmax(0, 1fr) auto"
        },
        "& .fui-Checkbox__label": {
            paddingTop: "2px",
            paddingBottom: "2px"
        },
        "& .fui-Button:not(.fui-Toolbar .fui-Button)": {
            minHeight: "24px",
            fontSize: tokens.fontSizeBase200,
            paddingTop: "2px",
            paddingBottom: "2px"
        }
    },
    content: {
        display: "flex",
        flexDirection: "column",
        gap: tokens.spacingVerticalS,
        flex: "1",
        minHeight: "0",
        overflowY: "auto"
    },
    objectFields: {
        display: "flex",
        flexDirection: "column",
        gap: "4px",
        minWidth: "0"
    },
    requestEditor: {
        flex: "1",
        minHeight: "200px",
        position: "relative"
    },
    serviceInfo: {
        display: "flex",
        flexDirection: "column",
        height: "100%"
    },
    booleanField: {
        display: "grid",
        gridTemplateColumns: "minmax(100px, 160px) minmax(0, 1fr)",
        columnGap: "8px",
        alignItems: "start",
        "& .fui-Checkbox__indicator": {
            marginLeft: "0",
            marginTop: "4px",
            marginBottom: "4px"
        }
    },
    optionalField: {
        display: "grid",
        gridTemplateColumns: "24px minmax(0, 1fr)",
        alignItems: "start",
        "& > .fui-Checkbox": {
            marginLeft: "-8px"
        },
        "& > .fui-Checkbox .fui-Checkbox__indicator": {
            marginTop: "4px",
            marginBottom: "4px"
        }
    },
    heading: {
        display: "grid",
        flexShrink: 0,
        gridTemplateColumns: "24px minmax(0, 1fr) auto",
        columnGap: tokens.spacingHorizontalXS,
        alignItems: "center",
        "& > .fui-Checkbox": {
            marginLeft: "-8px"
        }
    },
    fieldTitle: {
        display: "flex",
        alignItems: "center",
        minHeight: "24px",
        gap: "4px",
        "& h5": {
            margin: "0"
        }
    },
    arrayHeader: {
        display: "flex",
        alignItems: "center",
        justifyContent: "space-between",
        gap: "4px"
    },
    arrayItem: {
        display: "grid",
        gridTemplateColumns: "minmax(0, 1fr) auto",
        columnGap: "4px",
        alignItems: "start"
    },
    arrayToolbar: {
        display: "flex",
        alignItems: "center",
        gap: "2px"
    },
    array: {
        display: "flex",
        flexDirection: "column",
        gap: "4px",
        "& button.fui-Button": {
            width: "24px",
            minWidth: "24px",
            height: "24px",
            minHeight: "24px",
            padding: "2px"
        },
        "& .fui-Button__icon": {
            width: "16px",
            height: "16px",
            fontSize: "16px"
        }
    },
    buttons: {
        display: "flex",
        gap: tokens.spacingHorizontalS
    },
    tableContainer: {
        overflowX: "auto",
        maxHeight: "400px"
    },
    jsonViewer: {
        height: "400px",
        minHeight: "400px",
        position: "relative"
    },
    inlineResponse: {
        display: "flex",
        flexDirection: "column",
        gap: tokens.spacingVerticalS
    },
    dockedResponse: {
        display: "flex",
        flexDirection: "column",
        gap: tokens.spacingVerticalS,
        height: "100%",
        overflowY: "auto"
    },
    dockedJsonViewer: {
        flex: "1",
        minHeight: "140px",
        position: "relative"
    }
});

//  Default text ESP returns when an ECM method has no help / description
const PLACEHOLDER_TEXT = ["No description available", "No Help available"];

type SubmitFormat = "json" | "soap";
type EditorFormat = SubmitFormat | "rest";

const serviceInfoTabs: { id: RjsfTab, label: string }[] = [
    { id: "wsdl", label: nlsHPCC.WSDL },
    { id: "xsd", label: nlsHPCC.XSD },
    { id: "reqxml_", label: nlsHPCC.XMLRequest },
    { id: "respxml_", label: nlsHPCC.XMLResponse },
    { id: "reqjson_", label: nlsHPCC.JSONRequest },
    { id: "respjson_", label: nlsHPCC.JSONResponse }
];

const ServiceInfo: React.FunctionComponent<{
    url: string;
    mode: "text" | "json" | "xml";
}> = ({ url, mode }) => {
    const styles = useStyles();
    const [text, setText] = React.useState<string>();
    const [error, setError] = React.useState<string>();
    const [retryCount, setRetryCount] = React.useState(0);

    React.useEffect(() => {
        const controller = new AbortController();
        setText(undefined);
        setError(undefined);
        fetch(url, { credentials: "include", signal: controller.signal }).then(async response => {
            if (!response.ok) throw new Error(`${response.status} ${response.statusText}`);
            const text = await response.text();
            const result = mode !== "xml" ? text : formatXml(text);
            if (!controller.signal.aborted) setText(result);
        }).catch(err => {
            if (!controller.signal.aborted) {
                logger.warning(err);
                setError(err instanceof Error ? err.message : String(err));
            }
        });
        return () => controller.abort();
    }, [url, mode, retryCount]);

    return <div className={styles.serviceInfo} aria-busy={text === undefined && !error}>
        {error && <MessageBar intent="error">
            <MessageBarBody>{error}</MessageBarBody>
            <MessageBarActions><Button onClick={() => setRetryCount(count => count + 1)}>{nlsHPCC.Retry}</Button></MessageBarActions>
        </MessageBar>}
        <div className={styles.requestEditor}>
            <SourceEditor mode={mode} text={text ?? ""} toolbar="floating" readonly />
        </div>
    </div>;
};

interface InclusionState {
    omitted: Map<string, FieldPathList>;
    fields: Map<string, boolean>;
    changed: () => void;
    bulk: { included: boolean, revision: number, paths?: Set<string> };
}

const InclusionContext = React.createContext<InclusionState | undefined>(undefined);
const DefaultSchemaField = getDefaultRegistry().fields.SchemaField;

const OptionalSchemaField = (props: FieldProps) => {
    const styles = useStyles();
    const inclusion = React.useContext(InclusionContext);
    const omitted = inclusion?.omitted;
    const fields = inclusion?.fields;
    const changed = inclusion?.changed;
    const bulk = inclusion?.bulk;
    const appliedBulkRevision = React.useRef<number>(undefined);
    const id = React.useId();
    const [included, setIncluded] = React.useState(true);
    const path = props.fieldPathId.path;
    const pathKey = JSON.stringify(path);
    const uiOptions = getUiOptions(props.uiSchema);
    const resolved = props.registry.schemaUtils.retrieveSchema(props.schema, props.formData);
    const optional = path.length > 0 && typeof path[path.length - 1] !== "number" && !props.required && uiOptions.widget !== "hidden" && !uiOptions.hpccWrappedArray;
    const properties = Object.entries(resolved.properties ?? {});
    const arrayProperty = resolved.type === "object" && properties.length === 1 && !resolved.additionalProperties &&
        typeof properties[0][1] === "object" && props.registry.schemaUtils.retrieveSchema(properties[0][1], undefined).type === "array" ? properties[0][0] : undefined;

    React.useLayoutEffect(() => {
        if (bulk && appliedBulkRevision.current !== bulk.revision) {
            appliedBulkRevision.current = bulk.revision;
            setIncluded(bulk.paths ? bulk.paths.has(pathKey) : bulk.included);
        }
    }, [bulk, pathKey]);

    React.useLayoutEffect(() => {
        if (optional && !included) omitted?.set(id, JSON.parse(pathKey));
        if (optional) {
            fields?.set(id, included);
            changed?.();
        }
        return () => {
            omitted?.delete(id);
            if (fields?.delete(id)) changed?.();
        };
    }, [omitted, fields, changed, id, pathKey, optional, included]);

    let uiSchema = resolved.type === "string" ? { ...props.uiSchema, "ui:options": { ...uiOptions, emptyValue: "" } } : props.uiSchema;
    if (arrayProperty) {
        const childUiSchema = props.uiSchema?.[arrayProperty] ?? {};
        const parentTitle = uiOptions.title ?? resolved.title ?? props.name;
        const childTitle = getUiOptions(childUiSchema).title ?? arrayProperty;
        uiSchema = {
            ...props.uiSchema,
            "ui:options": { ...uiOptions, hpccArrayWrapper: true },
            [arrayProperty]: {
                ...childUiSchema,
                "ui:title": `${parentTitle} / ${childTitle}`,
                "ui:options": { ...getUiOptions(childUiSchema), hpccWrappedArray: optional }
            }
        };
    }
    const field = <DefaultSchemaField {...props} uiSchema={uiSchema} disabled={props.disabled || (optional && !included)} />;
    if (!optional || !omitted) return field;
    return <div className={styles.optionalField}>
        <Checkbox checked={included} disabled={props.disabled || props.readonly} aria-label={`${nlsHPCC.IncludeParameter}: ${path.join(".")}`} onChange={(_, data) => setIncluded(data.checked === true)} />
        <div>{field}</div>
    </div>;
};

const optionalFields = { SchemaField: OptionalSchemaField };

const BooleanWidget = (props: WidgetProps) => {
    const styles = useStyles();
    const { id, label, hideLabel, required, disabled } = props;
    if (hideLabel) return <Widgets.CheckboxWidget {...props} />;
    return <div className={styles.booleanField}>
        <Label htmlFor={id} required={required} disabled={disabled}>{label}</Label>
        <div><Widgets.CheckboxWidget {...props} label="" /></div>
    </div>;
};

const compactWidgets = { CheckboxWidget: BooleanWidget };

const CompactTitleField = ({ id, title, optionalDataControl }: TitleFieldProps) => {
    const styles = useStyles();
    return <div id={id} className={styles.fieldTitle}>
        <Subtitle2 as="h5">{title}</Subtitle2>
        {optionalDataControl}
    </div>;
};

const CompactArrayFieldTemplate = (props: ArrayFieldTemplateProps) => {
    const styles = useStyles();
    const { fieldPathId, schema, uiSchema, registry, title, required, optionalDataControl, disabled, readonly, items, canAdd, onAddClick } = props;
    const uiOptions = getUiOptions(uiSchema);
    const TitleTemplate = getTemplate("ArrayFieldTitleTemplate", registry, uiOptions);
    const DescriptionTemplate = getTemplate("ArrayFieldDescriptionTemplate", registry, uiOptions);
    const { AddButton } = registry.templates.ButtonTemplates;
    return <div className={styles.array}>
        <div className={styles.arrayHeader}>
            {React.createElement(TitleTemplate, { fieldPathId, title: uiOptions.title ?? title, required, schema, uiSchema, registry, optionalDataControl })}
            {canAdd && <AddButton id={buttonId(fieldPathId, "add")} className="rjsf-array-item-add" onClick={onAddClick} disabled={disabled || readonly} uiSchema={uiSchema} registry={registry} />}
        </div>
        {React.createElement(DescriptionTemplate, { fieldPathId, description: uiOptions.description ?? schema.description, schema, uiSchema, registry })}
        {items}
    </div>;
};

const CompactArrayFieldItemTemplate = (props: ArrayFieldItemTemplateProps) => {
    const styles = useStyles();
    const { children, buttonsProps, hasToolbar, registry, uiSchema } = props;
    const ButtonsTemplate = getTemplate("ArrayFieldItemButtonsTemplate", registry, getUiOptions(uiSchema));
    return <div className={styles.arrayItem}>
        <div>{children}</div>
        {hasToolbar && <div className={styles.arrayToolbar}>{React.createElement(ButtonsTemplate, buttonsProps)}</div>}
    </div>;
};

const CompactObjectFieldTemplate = (props: ObjectFieldTemplateProps) => {
    const styles = useStyles();
    const { title, description, properties, required, disabled, readonly, uiSchema, fieldPathId, schema, formData, optionalDataControl, onAddProperty, registry } = props;
    const uiOptions = getUiOptions(uiSchema);
    const TitleFieldTemplate = getTemplate("TitleFieldTemplate", registry, uiOptions);
    const DescriptionFieldTemplate = getTemplate("DescriptionFieldTemplate", registry, uiOptions);
    const { AddButton } = registry.templates.ButtonTemplates;
    const showOptionalDataControlInTitle = !readonly && !disabled;

    return <>
        {title && !uiOptions.hpccArrayWrapper && React.createElement(TitleFieldTemplate, { id: titleId(fieldPathId), title, required, schema, uiSchema, registry, optionalDataControl: showOptionalDataControlInTitle ? optionalDataControl : undefined })}
        {description && React.createElement(DescriptionFieldTemplate, { id: descriptionId(fieldPathId), description, schema, uiSchema, registry })}
        <div className={styles.objectFields}>
            {!showOptionalDataControlInTitle && optionalDataControl}
            {properties.map(property => <React.Fragment key={property.name}>{property.content}</React.Fragment>)}
            {canExpand(schema, uiSchema, formData) &&
                <AddButton id={buttonId(fieldPathId, "add")} className="rjsf-object-property-expand" onClick={onAddProperty} disabled={disabled || readonly} uiSchema={uiSchema} registry={registry} />
            }
        </div>
    </>;
};

const compactTemplates = {
    ObjectFieldTemplate: CompactObjectFieldTemplate,
    TitleFieldTemplate: CompactTitleField,
    ArrayFieldTemplate: CompactArrayFieldTemplate,
    ArrayFieldItemTemplate: CompactArrayFieldItemTemplate
};

function cellText(value: any): string {
    if (value === undefined || value === null) return "";
    if (typeof value === "object") return JSON.stringify(value);
    return String(value);
}

interface DatasetTableProps {
    name: string;
    rows: object[];
}

//  Flattens nested (non-array) objects into dotted column names, e.g. "name.first"
function flattenRow(row: any, prefix = "", target: { [key: string]: any } = {}): { [key: string]: any } {
    for (const key in row ?? {}) {
        const value = row[key];
        if (value && typeof value === "object" && !Array.isArray(value)) {
            flattenRow(value, `${prefix}${key}.`, target);
        } else {
            target[`${prefix}${key}`] = value;
        }
    }
    return target;
}

const DatasetTable: React.FunctionComponent<DatasetTableProps> = ({ name, rows }) => {
    const styles = useStyles();
    const flatRows = React.useMemo(() => rows.map(row => flattenRow(row)), [rows]);
    const columns = React.useMemo(() => {
        const retVal: string[] = [];
        flatRows.forEach(row => Object.keys(row).forEach(key => {
            if (!retVal.includes(key)) retVal.push(key);
        }));
        return retVal;
    }, [flatRows]);

    return <div>
        <Subtitle2>{name}</Subtitle2>
        <div className={styles.tableContainer}>
            <Table size="small" aria-label={name}>
                <TableHeader>
                    <TableRow>
                        {columns.map(col => <TableHeaderCell key={col}>{col}</TableHeaderCell>)}
                    </TableRow>
                </TableHeader>
                <TableBody>
                    {flatRows.map((row, idx) => <TableRow key={idx}>
                        {columns.map(col => <TableCell key={col}>{cellText(row[col])}</TableCell>)}
                    </TableRow>)}
                </TableBody>
            </Table>
        </div>
    </div>;
};

export interface RjsfServiceFormProps {
    //  URL of the rjsf envelope (relative to baseUrl)
    envelopeUrl: string;
    //  Origin hosting the service, defaults to the current origin
    baseUrl?: string;
    //  Raw URL parameters - ".Field.Sub=value" entries are used to prefill the form
    params?: { [key: string]: any };
    //  Standalone service pages dock the response separately; embedded forms keep it inline.
    responseTarget?: HTMLElement | null;
    selectedTab?: RjsfTab;
    onTabSelect?: (tab: RjsfTab, replace?: boolean) => void;
}

export const RjsfServiceForm: React.FunctionComponent<RjsfServiceFormProps> = ({
    envelopeUrl,
    baseUrl,
    params,
    responseTarget,
    selectedTab,
    onTabSelect
}) => {
    const styles = useStyles();
    const formId = React.useId();

    const [envelope, setEnvelope] = React.useState<RjsfEnvelope>();
    const [loadError, setLoadError] = React.useState<RjsfFetchError>();
    const [loading, setLoading] = React.useState(true);
    const [retryCount, setRetryCount] = React.useState(0);

    const prefill = React.useMemo(() => {
        try {
            return { ...parseDottedParams(params), error: undefined };
        } catch (err) {
            logger.warning(err);
            return { formData: {}, hasValues: false, error: err instanceof Error ? err.message : String(err) };
        }
    }, [params]);
    const restVersion = React.useMemo(() => new URL(joinUrl(baseUrl, envelopeUrl), window.location.href).searchParams.get("ver_") ?? undefined, [baseUrl, envelopeUrl]);
    const buildEditorText = React.useCallback((format: EditorFormat, requestEnvelope: RjsfEnvelope, data: object) =>
        format === "json" ? JSON.stringify(buildSubmitRequest(requestEnvelope, data).body, null, 4) :
            format === "rest" ? buildRestRequest(baseUrl, requestEnvelope, data, restVersion) :
                formatXml(buildSoapRequest(requestEnvelope, data).body, true), [baseUrl, restVersion]);
    const [formData, setFormData] = React.useState<object>({});
    const [submitting, setSubmitting] = React.useState(false);
    const [response, setResponse] = React.useState<any>();
    const [xmlResponse, setXmlResponse] = React.useState<string>();
    const [responseFormat, setResponseFormat] = React.useState<SubmitFormat>("json");
    const activeSubmission = React.useRef<symbol>(undefined);
    const [submitError, setSubmitError] = React.useState<string>();
    const omitted = React.useRef(new Map<string, FieldPathList>());
    const inclusionFields = React.useRef(new Map<string, boolean>());
    const [inclusionRevision, inclusionChanged] = React.useReducer(count => count + 1, 0);
    const [bulk, setBulk] = React.useState<InclusionState["bulk"]>({ included: true, revision: 0 });
    const pendingBulkEditor = React.useRef(false);
    const [requestTab, setRequestTab] = React.useState<"form" | EditorFormat>(selectedTab === "soap" || selectedTab === "json" ? selectedTab : selectedTab === "restrequest" ? "rest" : "form");
    const requestTabRef = React.useRef(requestTab);
    requestTabRef.current = requestTab;
    const [requestFormat, setRequestFormat] = React.useState<EditorFormat>(selectedTab === "soap" ? "soap" : selectedTab === "restrequest" ? "rest" : "json");
    const [infoTab, setInfoTab] = React.useState<RjsfTab | undefined>(selectedTab && selectedTab !== "form" && selectedTab !== "soap" && selectedTab !== "json" && selectedTab !== "restrequest" ? selectedTab : undefined);
    const syncedTab = React.useRef(selectedTab);
    const [requestText, setRequestText] = React.useState("");
    const syncedRequestText = React.useRef("");
    const [editorError, setEditorError] = React.useState<string>();
    const inclusion = React.useMemo((): InclusionState => ({
        omitted: omitted.current, fields: inclusionFields.current, changed: inclusionChanged, bulk
    }), [bulk]);
    const [resetCount, setResetCount] = React.useState(0);

    React.useLayoutEffect(() => {
        let cancelled = false;
        const controller = new AbortController();
        activeSubmission.current = undefined;
        setEnvelope(undefined);
        setLoading(true);
        setLoadError(undefined);
        setSubmitting(false);
        setResponse(undefined);
        setXmlResponse(undefined);
        setSubmitError(undefined);
        pendingBulkEditor.current = false;
        setRequestText("");
        syncedRequestText.current = "";
        setEditorError(undefined);
        if (prefill.error) {
            setLoadError(new RjsfFetchError("invalid", prefill.error));
            setLoading(false);
            return;
        }
        fetchRjsfEnvelope(joinUrl(baseUrl, envelopeUrl), controller.signal).then(env => {
            if (!cancelled) {
                setEnvelope(env);
            }
        }).catch(e => {
            if (!cancelled) {
                logger.debug(e);
                setLoadError(e instanceof RjsfFetchError ? e : new RjsfFetchError("network", String(e)));
            }
        }).finally(() => {
            if (!cancelled) {
                setLoading(false);
            }
        });
        return () => {
            cancelled = true;
            controller.abort();
            activeSubmission.current = undefined;
        };
    }, [baseUrl, envelopeUrl, prefill, retryCount]);

    const initialFormData = React.useMemo(() => envelope ?
        rehydrateDataUrls(coerceToSchema(prefill.formData, envelope.schema), envelope.schema) as object :
        prefill.formData, [envelope, prefill]);
    const schema = React.useMemo((): RJSFSchema | undefined => {
        if (!envelope) return undefined;
        //  Explicit URL values replace any defaults (matches legacy "noDefaultValue" behaviour)
        return prefill.hasValues ? stripDefaults(envelope.schema) : envelope.schema;
    }, [envelope, prefill.hasValues]);

    const prepareData = React.useCallback((data: unknown, requestSchema: RJSFSchema) => {
        const utils = createSchemaUtils(validator, requestSchema);
        return prepareRjsfData(data, requestSchema, omitted.current.values(), (fieldSchema, value) => utils.retrieveSchema(fieldSchema, value));
    }, []);

    React.useLayoutEffect(() => {
        setFormData(initialFormData);
        omitted.current.clear();
        setBulk(current => ({ included: true, revision: current.revision + 1 }));
        setResetCount(count => count + 1);
        const tab = requestTabRef.current;
        if (envelope && schema && tab !== "form") {
            try {
                const data = prepareData(createSchemaUtils(validator, schema).getDefaultFormState(schema, initialFormData), schema);
                if (!data || typeof data !== "object" || Array.isArray(data)) throw new Error("Request data must be an object");
                const text = buildEditorText(tab, envelope, data);
                syncedRequestText.current = text;
                setRequestText(text);
            } catch (err) {
                logger.warning(err);
                setEditorError(err instanceof Error ? err.message : String(err));
            }
        }
    }, [initialFormData, envelope, schema, prepareData, buildEditorText]);

    const requestValidator = React.useMemo((): ValidatorType => ({
        isValid: validator.isValid.bind(validator),
        rawValidation: validator.rawValidation.bind(validator),
        validateFormData: (data, requestSchema, customValidate, transformErrors, uiSchema) =>
            validator.validateFormData(prepareData(data, requestSchema), requestSchema, customValidate, transformErrors, uiSchema)
    }), [prepareData]);

    const submitRequest = React.useCallback((format: SubmitFormat, data: object, text?: string) => {
        if (!envelope) return;
        const submissionId = Symbol();
        activeSubmission.current = submissionId;
        setSubmitting(true);
        setSubmitError(undefined);
        setResponse(undefined);
        setXmlResponse(undefined);
        const submission = format === "soap" ?
            submitSoapForm(baseUrl, { ...buildSoapRequest(envelope, data), ...(text !== undefined ? { body: text } : {}) }).then(result => {
                if (submissionId === activeSubmission.current) {
                    setResponseFormat("soap");
                    setXmlResponse(result);
                }
            }) :
            submitRjsfForm(baseUrl, { url: envelope.submit.url, body: text ?? buildSubmitRequest(envelope, data).body }).then(result => {
                if (submissionId === activeSubmission.current) {
                    setResponseFormat("json");
                    setResponse(result);
                }
            });
        submission.catch(err => {
            if (submissionId === activeSubmission.current) {
                logger.error(err);
                setSubmitError(err instanceof Error ? err.message : String(err));
            }
        }).finally(() => {
            if (submissionId === activeSubmission.current) setSubmitting(false);
        });
    }, [baseUrl, envelope]);

    const onSubmit = React.useCallback((e: IChangeEvent) => {
        if (!envelope || !schema) return;
        try {
            const data = prepareData(e.formData, schema);
            if (!data || typeof data !== "object" || Array.isArray(data)) {
                throw new Error("ESP request data must be an object");
            }
            setEditorError(undefined);
            submitRequest("json", data);
        } catch (err) {
            logger.warning(err);
            setEditorError(err instanceof Error ? err.message : String(err));
        }
    }, [envelope, schema, prepareData, submitRequest]);

    const importRequest = React.useCallback((data: object) => {
        const restored = schema ? rehydrateDataUrls(data, schema, envelope?.schema ?? schema, formData) : data;
        if (!restored || typeof restored !== "object" || Array.isArray(restored)) throw new Error("Request data must be an object");
        const paths = new Set<string>();
        const visit = (value: unknown, path: FieldPathList) => {
            paths.add(JSON.stringify(path));
            if (value && typeof value === "object") {
                for (const [key, child] of Object.entries(value)) visit(child, [...path, Array.isArray(value) ? Number(key) : key]);
            }
        };
        visit(restored, []);
        setFormData(restored);
        setBulk(current => ({ included: true, revision: current.revision + 1, paths }));
        setResetCount(count => count + 1);
    }, [schema, envelope, formData]);

    const switchRequestTab = React.useCallback((next: "form" | EditorFormat) => {
        if (next === requestTab) return true;
        if (!envelope || !schema) return false;
        try {
            const data = requestTab === "form" || requestText === syncedRequestText.current ?
                prepareData(formData, schema) : parseRequestEditor(requestText, requestTab, envelope, true);
            if (!data || typeof data !== "object" || Array.isArray(data)) throw new Error("Request data must be an object");
            // Unchanged payloads cannot represent excluded fields' retained values or child inclusion.
            if (requestTab !== "form" && requestText !== syncedRequestText.current) importRequest(data);
            if (next !== "form") {
                const text = buildEditorText(next, envelope, data);
                syncedRequestText.current = text;
                setRequestText(text);
                setRequestFormat(next);
            }
            setEditorError(undefined);
            setRequestTab(next);
            return true;
        } catch (err) {
            logger.warning(err);
            setEditorError(err instanceof Error ? err.message : String(err));
            return false;
        }
    }, [envelope, schema, requestTab, prepareData, formData, requestText, importRequest, buildEditorText]);

    const onIncludeAll = (included: boolean) => {
        try {
            if (requestTab !== "form" && envelope) {
                if (requestText !== syncedRequestText.current) {
                    importRequest(parseRequestEditor(requestText, requestTab, envelope, true));
                }
                pendingBulkEditor.current = true;
            }
            setEditorError(undefined);
            setBulk(current => ({ included, revision: current.revision + 1 }));
        } catch (err) {
            logger.warning(err);
            setEditorError(err instanceof Error ? err.message : String(err));
        }
    };

    React.useLayoutEffect(() => {
        // Wait for the hidden form's inclusion controls to update their omitted paths.
        if (!pendingBulkEditor.current || !envelope || !schema || requestTab === "form" ||
            Array.from(inclusionFields.current.values()).some(included => included !== bulk.included)) return;
        pendingBulkEditor.current = false;
        try {
            const data = prepareData(createSchemaUtils(validator, schema).getDefaultFormState(schema, formData), schema);
            if (!data || typeof data !== "object" || Array.isArray(data)) throw new Error("Request data must be an object");
            const text = buildEditorText(requestTab, envelope, data);
            syncedRequestText.current = text;
            setRequestText(text);
        } catch (err) {
            logger.warning(err);
            setEditorError(err instanceof Error ? err.message : String(err));
        }
    }, [envelope, schema, requestTab, bulk, inclusionRevision, prepareData, formData, buildEditorText]);

    const requestTabId = requestTab === "rest" ? "restrequest" : requestTab;

    React.useEffect(() => {
        if (!selectedTab || selectedTab === syncedTab.current || loading || loadError) return;
        syncedTab.current = selectedTab;
        if (selectedTab === (infoTab ?? requestTabId)) return;
        if (selectedTab === "form" || selectedTab === "soap" || selectedTab === "json" || selectedTab === "restrequest") {
            if (switchRequestTab(selectedTab === "restrequest" ? "rest" : selectedTab)) setInfoTab(undefined);
            else onTabSelect?.(infoTab ?? requestTabId, true);
        } else {
            setInfoTab(selectedTab);
        }
    }, [selectedTab, loading, loadError, infoTab, requestTabId, switchRequestTab, onTabSelect]);

    const submitEditor = () => {
        if (!envelope || requestTab === "form") return;
        try {
            const data = parseRequestEditor(requestText, requestTab, envelope);
            setEditorError(undefined);
            // A REST call is submitted as the equivalent JSON request.
            submitRequest(requestTab === "rest" ? "json" : requestTab, data, requestTab === "rest" ? undefined : requestText);
        } catch (err) {
            logger.warning(err);
            setEditorError(err instanceof Error ? err.message : String(err));
        }
    };

    const onReset = React.useCallback(() => {
        setFormData(initialFormData);
        omitted.current.clear();
        setBulk(current => ({ included: true, revision: current.revision + 1 }));
        setResetCount(count => count + 1);
        setResponse(undefined);
        setXmlResponse(undefined);
        setSubmitError(undefined);
        setEditorError(undefined);
        if (envelope && schema && requestTab !== "form") {
            const data = prepareData(createSchemaUtils(validator, schema).getDefaultFormState(schema, initialFormData), schema);
            if (!data || typeof data !== "object" || Array.isArray(data)) throw new Error("Request data must be an object");
            const text = buildEditorText(requestTab, envelope, data);
            syncedRequestText.current = text;
            setRequestText(text);
        }
    }, [initialFormData, envelope, schema, requestTab, prepareData, buildEditorText]);

    const exceptions = React.useMemo(() => xmlResponse !== undefined ? findXmlExceptions(xmlResponse) : findExceptions(response), [response, xmlResponse]);
    const responseText = React.useMemo(() => xmlResponse !== undefined ? formatXml(xmlResponse) : JSON.stringify(response, undefined, 4) ?? "", [response, xmlResponse]);
    const datasets = React.useMemo(() => findDatasets(response), [response]);
    const responseContent = <div className={responseTarget === undefined ? styles.inlineResponse : styles.dockedResponse}>
        {submitting && <Spinner label={nlsHPCC.Loading} />}
        {submitError &&
            <MessageBar intent="error">
                <MessageBarBody>{submitError}</MessageBarBody>
            </MessageBar>
        }
        {exceptions.map((e, idx) =>
            <MessageBar key={`exception_${idx}`} intent="error">
                <MessageBarBody>
                    <MessageBarTitle>{nlsHPCC.Exception}{e.Code !== undefined ? ` (${e.Code})` : ""}</MessageBarTitle>
                    {e.Message}
                </MessageBarBody>
            </MessageBar>
        )}
        {datasets.map(ds => <DatasetTable key={ds.name} name={ds.name} rows={ds.rows} />)}
        {(responseTarget !== undefined || response !== undefined || xmlResponse !== undefined) &&
            <div className={responseTarget === undefined ? undefined : styles.dockedJsonViewer}>
                {responseTarget === undefined && <Subtitle2>{nlsHPCC.Response}</Subtitle2>}
                <div className={responseTarget === undefined ? styles.jsonViewer : styles.dockedResponse}>
                    <SourceEditor mode={responseFormat === "soap" ? "xml" : "json"} text={responseText} toolbar="floating" readonly />
                </div>
            </div>
        }
    </div>;

    let loadMessage: React.ReactNode;
    if (loadError) {
        const signInUrl = new URL(joinUrl(baseUrl, envelopeUrl), window.location.href);
        signInUrl.searchParams.delete("rjsf_");
        signInUrl.searchParams.set("form", "");
        loadMessage = <MessageBar intent={loadError.kind === "unauthorized" ? "warning" : "error"}>
            <MessageBarBody>
                <MessageBarTitle>{loadError.kind === "unauthorized" ? nlsHPCC.ReactFormAuthRequired : nlsHPCC.ReactFormLoadFailed}</MessageBarTitle>
                {loadError.kind !== "unauthorized" && loadError.message}
            </MessageBarBody>
            <MessageBarActions>
                {loadError.kind === "unauthorized" &&
                    <Link href={signInUrl.href} target="_blank" rel="noreferrer">{nlsHPCC.SignIn}</Link>
                }
                <Button onClick={() => setRetryCount(retryCount + 1)}>{nlsHPCC.Retry}</Button>
            </MessageBarActions>
        </MessageBar>;
    }

    const description = envelope?.description && !PLACEHOLDER_TEXT.includes(envelope.description) ? envelope.description : undefined;
    const help = envelope?.help && !PLACEHOLDER_TEXT.includes(envelope.help) ? envelope.help : undefined;
    const includedFields = Array.from(inclusionFields.current.values());
    const allIncluded = includedFields.every(Boolean);
    const someIncluded = includedFields.some(Boolean);
    const selectedInfo = serviceInfoTabs.find(tab => tab.id === infoTab);
    const infoUrl = new URL(joinUrl(baseUrl, envelopeUrl), window.location.href);
    const infoOptions = rjsfOptionsFromUrl(infoUrl);
    infoUrl.search = "";
    for (const [key, value] of infoOptions) infoUrl.searchParams.append(key, value);
    if (selectedInfo) infoUrl.searchParams.set(selectedInfo.id, "");
    infoUrl.searchParams.set("legacy", "");

    const unavailable = loading || !!loadError;

    return <div className={styles.root} aria-busy={loading}>
        <div className={styles.heading}>
            <Checkbox checked={allIncluded ? true : someIncluded ? "mixed" : false} disabled={unavailable || !!infoTab || submitting || includedFields.length === 0} aria-label={nlsHPCC.IncludeAllOptionalParameters} onChange={(_, data) => onIncludeAll(data.checked === true)} />
            <Title3 as="h2">{envelope?.requestLabel || envelope?.method}</Title3>
            <div className={styles.buttons}>
                <Button appearance="primary" type={requestTab === "form" ? "submit" : "button"} form={requestTab === "form" ? formId : undefined} disabled={unavailable || !!infoTab || submitting || !schema} onClick={requestTab === "form" ? undefined : submitEditor}>{nlsHPCC.Submit}</Button>
                <Button type="button" onClick={onReset} disabled={unavailable || !!infoTab || submitting || !schema}>{nlsHPCC.Reset}</Button>
            </div>
        </div>
        {responseTarget !== undefined &&
            <OverflowTabList selected={infoTab ?? requestTabId} size="small" tabs={[
                { id: "form", label: nlsHPCC.Form },
                { id: "soap", label: nlsHPCC.SOAP },
                { id: "json", label: nlsHPCC.JSON },
                { id: "restrequest", label: nlsHPCC.REST },
                ...serviceInfoTabs
            ].map(tab => ({ ...tab, disabled: submitting || unavailable }))} onTabSelect={({ id }) => {
                if (id === "form" || id === "soap" || id === "json" || id === "restrequest") {
                    if (switchRequestTab(id === "restrequest" ? "rest" : id)) {
                        setInfoTab(undefined);
                        onTabSelect?.(id);
                    }
                } else {
                    const tab = serviceInfoTabs.find(tab => tab.id === id);
                    if (tab) {
                        setInfoTab(tab.id);
                        onTabSelect?.(tab.id);
                    }
                }
            }} />
        }
        <div className={styles.content}>
            {loading && responseTarget === undefined && <Spinner label={nlsHPCC.Loading} />}
            {loadMessage}
            {!infoTab && editorError && <MessageBar intent="error"><MessageBarBody>{editorError}</MessageBarBody></MessageBar>}
            {(description || help) && <div hidden={unavailable}>
                {description && <div><Text italic>{description}</Text></div>}
                {help && <div><Text size={200}>{help}</Text></div>}
            </div>}
            {!unavailable && schema &&
                <div hidden={!!infoTab || requestTab !== "form"} role={responseTarget !== undefined ? "tabpanel" : undefined} aria-label={nlsHPCC.Form}>
                    <InclusionContext.Provider value={inclusion}>
                        <Form id={formId} key={resetCount} templates={compactTemplates} widgets={compactWidgets} fields={optionalFields} schema={schema} uiSchema={envelope?.uiSchema} validator={requestValidator} formData={formData} onChange={e => setFormData(e.formData)} onSubmit={onSubmit} showErrorList="top" noHtml5Validate>
                            <></>
                        </Form>
                    </InclusionContext.Provider>
                </div>
            }
            {responseTarget !== undefined && <div hidden={unavailable || !!infoTab || requestTab === "form"} className={styles.requestEditor} role="tabpanel" aria-label={requestFormat === "soap" ? nlsHPCC.SOAP : requestFormat === "rest" ? nlsHPCC.REST : nlsHPCC.JSON}>
                <SourceEditor mode={requestFormat === "soap" ? "xml" : requestFormat === "rest" ? "text" : "json"} text={requestText} toolbar="floating" onTextChange={setRequestText} readonly={submitting || unavailable} />
            </div>}
            {selectedInfo && <div className={styles.requestEditor} role="tabpanel" aria-label={selectedInfo.label}>
                <ServiceInfo key={selectedInfo.id} url={infoUrl.href} mode={selectedInfo.id === "reqjson_" || selectedInfo.id === "respjson_" ? "json" : "xml"} />
            </div>}
            {responseTarget === undefined ?
                (submitting || submitError || response !== undefined || xmlResponse !== undefined) && responseContent :
                responseTarget && createPortal(responseContent, responseTarget)}
        </div>
    </div>;
};

export default RjsfServiceForm;
