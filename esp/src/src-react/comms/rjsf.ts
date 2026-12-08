import { RJSF_REF_KEY } from "@rjsf/utils";
import type { FieldPathList, RJSFMarkedSchema, RJSFSchema, UiSchema } from "@rjsf/utils";

//  Envelope returned by ESP "?rjsf_" requests
//  See https://rjsf-team.github.io/react-jsonschema-form/docs/ for schema / uiSchema semantics
export interface RjsfUnsupported {
    path: string;
    hint: string;
}

export interface RjsfEnvelope {
    service: string;
    method?: string;
    version?: string;
    requestRoot?: string;
    soapRoot?: string;
    operationNamespace?: string;
    requestLabel?: string;
    description?: string;
    help?: string;
    submit: { url: string, method?: string };
    schema: RJSFSchema;
    uiSchema?: UiSchema;
    unsupported?: RjsfUnsupported[];
}

export type RjsfFetchErrorKind = "unauthorized" | "network" | "http" | "invalid";

export class RjsfFetchError extends Error {
    constructor(readonly kind: RjsfFetchErrorKind, message: string, readonly status?: number) {
        super(message);
        this.name = "RjsfFetchError";
    }
}

export function joinUrl(baseUrl: string | undefined, url: string): string {
    if (!baseUrl || /^[a-z]+:\/\//i.test(url)) return url;
    return baseUrl.replace(/\/+$/, "") + (url.startsWith("/") ? url : "/" + url);
}

async function fetchJson(url: string, init?: RequestInit): Promise<any> {
    let response: Response;
    try {
        response = await fetch(url, { credentials: "include", ...init });
    } catch (e) {
        //  fetch only rejects on network / CORS failures
        throw new RjsfFetchError("network", (e as Error)?.message ?? String(e));
    }
    if (response.status === 401 || response.status === 403) {
        throw new RjsfFetchError("unauthorized", response.statusText, response.status);
    }
    const text = await response.text();
    let json: any;
    try {
        json = text ? JSON.parse(text) : {};
    } catch (e) {
        throw new RjsfFetchError(response.ok ? "invalid" : "http", response.ok ? (e as Error).message : `${response.status} ${response.statusText}`, response.status);
    }
    if (!response.ok && !init?.method) {
        throw new RjsfFetchError("http", json?.error ?? `${response.status} ${response.statusText}`, response.status);
    }
    return json;
}

export async function fetchRjsfEnvelope(url: string, signal?: AbortSignal): Promise<RjsfEnvelope> {
    const json = await fetchJson(url, { signal });
    if (json?.error) {
        throw new RjsfFetchError("http", json.error);
    }
    if (!json?.schema || !json?.submit?.url) {
        throw new RjsfFetchError("invalid", "Response is not an rjsf envelope");
    }
    const requestUrl = new URL(url, window.location.href);
    const submitUrl = new URL(json.submit.url, requestUrl);
    appendRjsfOptions(requestUrl.searchParams, submitUrl.searchParams);
    json.submit.url = /^[a-z]+:\/\//i.test(json.submit.url) ? submitUrl.href : `${submitUrl.pathname}${submitUrl.search}${submitUrl.hash}`;
    return json as RjsfEnvelope;
}

export function espEnvelopeUrl(service: string, method: string, version?: string, options?: URLSearchParams): string {
    const params = rjsfParams(options, version);
    const query = params.toString();
    return `/${encodeURIComponent(service)}/${encodeURIComponent(method)}?rjsf_${query ? "&" + query : ""}`;
}

export const rjsfTabIds = ["form", "soap", "json", "wsdl", "xsd", "reqxml_", "respxml_", "reqjson_", "restrequest", "respjson_"] as const;
export type RjsfTab = typeof rjsfTabIds[number];

const rjsfUiParams = new Set(["rjsf_", "form", "form_", "legacy", "__querystring", ...rjsfTabIds]);

function appendRjsfOptions(source: URLSearchParams, target: URLSearchParams): void {
    for (const [key, value] of source) {
        if (!key.startsWith(".") && !rjsfUiParams.has(key) && !target.has(key)) target.append(key, value);
    }
}

function rjsfParams(options?: URLSearchParams, version?: string): URLSearchParams {
    const params = new URLSearchParams();
    if (options) appendRjsfOptions(options, params);
    if (version) params.set("ver_", version);
    return params;
}

export function rjsfOptionsFromUrl(url: URL): URLSearchParams {
    return rjsfParams(url.searchParams);
}

export function serviceWsdlUrl(service: string, version?: string, options?: URLSearchParams): string {
    const params = rjsfParams(options, version);
    const query = params.toString();
    return `/${encodeURIComponent(service)}/?${query ? query + "&" : ""}wsdl`;
}

export function rjsfTabFromUrl(url: URL): RjsfTab {
    return rjsfTabIds.find(tab => url.searchParams.has(tab)) ?? "form";
}

export function setRjsfTab(url: URL, tab: RjsfTab): URL {
    for (const id of rjsfTabIds) url.searchParams.delete(id);
    // Keep flag parameters bare, matching the existing service links.
    const query = url.searchParams.toString();
    url.search = `${query ? query + "&" : ""}${tab}`;
    return url;
}

export interface RjsfServiceLink {
    method: string;
    href: string;
}

function rjsfServicesUrl(service: string, version?: string, options?: URLSearchParams): string {
    const params = rjsfParams(options, version);
    const query = params.toString();
    return `/${encodeURIComponent(service)}/?rjsf_${query ? "&" + query : ""}`;
}

export async function fetchRjsfServiceLinks(service: string, version?: string, signal?: AbortSignal, options?: URLSearchParams): Promise<RjsfServiceLink[]> {
    const json = await fetchJson(rjsfServicesUrl(service, version, options), { signal });
    if (json?.error) {
        throw new RjsfFetchError("http", json.error);
    }
    if (!Array.isArray(json?.methods) || !json.methods.length) {
        throw new RjsfFetchError("invalid", "The service has no React forms");
    }
    return json.methods.filter((method: unknown) => typeof method === "string").map((method: string) => {
        const params = rjsfParams(options, json.version);
        const query = params.toString();
        return { method, href: `/${encodeURIComponent(service)}/${encodeURIComponent(method)}?${query ? query + "&" : ""}form` };
    });
}

export interface RjsfServiceInfo {
    name: string;
    port: number;
    protocol: "http" | "https";
    publicOrigin?: string;
}

export async function fetchRjsfServices(service: string, signal?: AbortSignal, options?: URLSearchParams): Promise<RjsfServiceInfo[]> {
    const json = await fetchJson(rjsfServicesUrl(service, undefined, options), { signal });
    if (!Array.isArray(json?.services)) {
        throw new RjsfFetchError("invalid", "Response is not an ESP service list");
    }
    const requestPort = Number.isInteger(json.requestPort) && json.requestPort > 0 ? json.requestPort : undefined;
    const publicOrigin = requestPort === undefined ? undefined : window.location.origin;
    return json.services.filter((item: any) => typeof item?.name === "string" && Number.isInteger(item?.port))
        .map((item: any) => ({
            name: item.name,
            port: item.port,
            protocol: item.protocol === "https" ? "https" : "http",
            ...(item.port === requestPort && publicOrigin ? { publicOrigin } : {})
        }));
}

export function rjsfServiceUrl(service: RjsfServiceInfo, current: Location | URL = window.location): string {
    const url = new URL(current.href);
    if (service.publicOrigin) {
        const publicEndpoint = new URL(service.publicOrigin);
        url.protocol = publicEndpoint.protocol;
        url.host = publicEndpoint.host;
    } else {
        url.protocol = service.protocol + ":";
        url.port = String(service.port);
    }
    url.pathname = `/${encodeURIComponent(service.name)}/`;
    const params = rjsfParams(url.searchParams);
    params.delete("ver_");
    params.set("form", "");
    url.search = params.toString();
    url.hash = "";
    return url.href;
}

export interface RjsfSubmitRequest {
    url: string;
    body: object | string;
}

function serializeRequestData(value: unknown, schema: RJSFSchema, rootSchema: RJSFSchema): unknown {
    const resolved: RJSFSchema = resolveRef(schema, rootSchema) ?? {};
    if (typeof value === "string" && resolved.format === "data-url") {
        return value.replace(/^data:[^,]*;base64,/, "");
    }
    if (Array.isArray(value)) {
        return value.map((item, index) => {
            const items = resolved.items;
            const itemSchema = Array.isArray(items) ? items[index] : items;
            return serializeRequestData(item, typeof itemSchema === "object" ? itemSchema : {}, rootSchema);
        });
    }
    if (value && typeof value === "object") {
        const retVal: Record<string, unknown> = {};
        const properties = getObjectProperties(resolved, new Set(Object.keys(value)), rootSchema);
        for (const [key, child] of Object.entries(value)) {
            if (child !== undefined) {
                const property = properties[key];
                retVal[key] = serializeRequestData(child, typeof property === "object" ? property : {}, rootSchema);
            }
        }
        return retVal;
    }
    return value;
}

// Keep inclusion independent of the editor value, including false, zero and empty strings.
export function prepareRjsfData(
    value: unknown,
    schema: RJSFSchema,
    omitted: Iterable<FieldPathList>,
    retrieveSchema: (schema: RJSFSchema, value: unknown) => RJSFSchema
): unknown {
    const excluded = new Set(Array.from(omitted, path => JSON.stringify(path)));
    const visit = (data: unknown, fieldSchema: RJSFSchema, path: FieldPathList, references: Set<string>): unknown => {
        if (excluded.has(JSON.stringify(path))) return undefined;
        const markedReference = fieldSchema.$ref ?? (fieldSchema as RJSFMarkedSchema)[RJSF_REF_KEY];
        const reference = typeof markedReference === "string" ? markedReference : undefined;
        if (data === undefined && reference && references.has(reference)) return undefined;
        const childReferences = reference ? new Set([...references, reference]) : references;
        const resolved = retrieveSchema(fieldSchema, data);
        if (resolved.type === "string" && data === undefined && !resolved.enum && !resolved.oneOf) {
            return "";
        }
        if (data === undefined && !resolved.enum && !resolved.oneOf) {
            if (resolved.type === "boolean") return false;
            if (resolved.type === "integer" || resolved.type === "number") return 0;
            if (resolved.type === "array") return [];
            if (resolved.type === "object") data = {};
        }
        if (Array.isArray(data)) {
            const items = resolved.items;
            return data.map((item, index) => {
                const itemSchema = Array.isArray(items) ? items[index] : items;
                return visit(item, typeof itemSchema === "object" ? itemSchema : {}, [...path, index], childReferences);
            });
        }
        if (data !== null && typeof data === "object") {
            const result: Record<string, unknown> = {};
            const properties = resolved.properties ?? {};
            const values = data as Record<string, unknown>;
            for (const key of new Set([...Object.keys(properties), ...Object.keys(values)])) {
                const property = properties[key];
                const child = visit(values[key], typeof property === "object" ? property : {}, [...path, key], childReferences);
                if (child !== undefined) result[key] = child;
            }
            return result;
        }
        return data;
    };
    return visit(value, schema, [], new Set());
}

export function buildSubmitRequest(envelope: RjsfEnvelope, formData: object = {}): RjsfSubmitRequest {
    const root = serializeRequestData(formData, envelope.schema, envelope.schema);
    return {
        url: envelope.submit.url,
        body: { [envelope.requestRoot || envelope.method || "request"]: root }
    };
}

export function buildRestRequestUrl(baseUrl: string | undefined, envelope: RjsfEnvelope, jsonRequest: unknown, version?: string): string {
    const rootName = envelope.requestRoot || envelope.method || "request";
    if (!jsonRequest || typeof jsonRequest !== "object" || Array.isArray(jsonRequest)) {
        throw new Error(`JSON request must contain "${rootName}"`);
    }
    // ESP samples can use the ESDL request label instead of the submission root.
    const sampleRoot = rootName in jsonRequest ? rootName : envelope.requestLabel || rootName;
    const formData = (jsonRequest as Record<string, unknown>)[sampleRoot];
    if (!formData || typeof formData !== "object" || Array.isArray(formData)) {
        throw new Error(`JSON request must contain "${rootName}"`);
    }
    const request = buildSubmitRequest(envelope, formData);
    const url = new URL(joinUrl(baseUrl, request.url), baseUrl || (typeof window !== "undefined" ? window.location.href : undefined));
    if (version) url.searchParams.set("ver_", version);
    const params = (request.body as Record<string, Record<string, unknown>>)[rootName];
    const append = (name: string, value: unknown, schema: RJSFSchema): void => {
        const resolved: RJSFSchema = resolveRef(schema, envelope.schema) ?? {};
        if (Array.isArray(value)) {
            const items = resolved.items;
            const itemSchema: RJSFSchema = !Array.isArray(items) && typeof items === "object" ? resolveRef(items, envelope.schema) ?? {} : {};
            const primitiveItems = typeof itemSchema.type === "string" && ["string", "number", "integer", "boolean"].includes(itemSchema.type);
            const newlineSafe = value.every(item => item !== null &&
                (typeof item !== "string" || (item.length > 0 && !/[\r\n]/.test(item))));
            if (!Array.isArray(items) && !itemSchema.enum && !itemSchema.oneOf && primitiveItems && newlineSafe) {
                url.searchParams.set(name, value.map(item => item === null ? "" : String(item)).join("\n"));
                return;
            }
            url.searchParams.set(`${name}.itemcount`, String(value.length));
            value.forEach((item, index) => {
                const itemSchema = Array.isArray(items) ? items[index] : items;
                append(`${name}.${index}`, item, typeof itemSchema === "object" ? itemSchema : {});
            });
        } else if (value !== null && typeof value === "object") {
            const entries = Object.entries(value);
            const properties = getObjectProperties(resolved, new Set(entries.map(([key]) => key)), envelope.schema);
            for (const [key, child] of entries) {
                const property = properties[key];
                const childSchema: RJSFSchema = typeof property === "object" ? resolveRef(property, envelope.schema) ?? {} : {};
                const items = childSchema.items;
                const itemSchema: RJSFSchema = typeof items === "object" && !Array.isArray(items) ? resolveRef(items, envelope.schema) ?? {} : {};
                // ESP primitive arrays omit the XML item tag; struct and enum arrays retain it.
                const primitiveWrapper = name !== "" && Object.keys(properties).length === 1 && Array.isArray(child) && !itemSchema.enum && !itemSchema.oneOf &&
                    itemSchema.type !== "object" && child.every(item => item === null || typeof item !== "object");
                append(primitiveWrapper ? name : name ? `${name}.${key}` : key, child, childSchema);
            }
        } else if (value !== undefined) {
            url.searchParams.set(name, value === null ? "" : String(value));
        }
    };
    append("", params, envelope.schema);
    return url.href;
}

export async function submitRjsfForm(baseUrl: string | undefined, request: RjsfSubmitRequest): Promise<any> {
    return fetchJson(joinUrl(baseUrl, request.url), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: typeof request.body === "string" ? request.body : JSON.stringify(request.body)
    });
}

export interface RjsfSoapRequest {
    url: string;
    body: string;
}

const SOAP_ENV_NS = "http://schemas.xmlsoap.org/soap/envelope/";

function escapeXml(value: string): string {
    return value.replace(/[<>&"']/g, ch => ({ "<": "&lt;", ">": "&gt;", "&": "&amp;", "\"": "&quot;", "'": "&apos;" })[ch]);
}

function xmlElement(name: string, value: any): string {
    if (value === undefined) return "";
    if (value === null) return `<${name} xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:nil="true"/>`;
    if (Array.isArray(value)) return value.map(item => xmlElement(name, item)).join("");
    if (typeof value === "object") {
        let attrs = "";
        let children = "";
        for (const key in value) {
            if (key.startsWith("@")) {
                if (value[key] !== undefined && value[key] !== null) {
                    attrs += ` ${key.substring(1)}="${escapeXml(String(value[key]))}"`;
                }
            } else {
                children += xmlElement(key, value[key]);
            }
        }
        return `<${name}${attrs}>${children}</${name}>`;
    }
    return `<${name}>${escapeXml(String(value))}</${name}>`;
}

//  JSON endpoints map onto their SOAP equivalents: "/Svc/Method.json" -> "/Svc/Method"
export function soapUrl(url: string): string {
    const queryPos = url.indexOf("?");
    let path = queryPos >= 0 ? url.substring(0, queryPos) : url;
    const query = queryPos >= 0 ? url.substring(queryPos) : "";
    path = path.replace(/\.json$/i, "");
    return path + query;
}

export function buildSoapRequest(envelope: RjsfEnvelope, formData: object = {}): RjsfSoapRequest {
    const request = buildSubmitRequest(envelope, formData);
    const [jsonRoot, root] = Object.entries(request.body)[0];
    const soapRoot = envelope.soapRoot || jsonRoot;
    const operationNamespace = envelope.operationNamespace ? ` xmlns="${escapeXml(envelope.operationNamespace)}"` : "";
    return {
        url: soapUrl(request.url),
        body: `<?xml version="1.0" encoding="UTF-8"?><soap:Envelope xmlns:soap="${SOAP_ENV_NS}"${operationNamespace}><soap:Body>${xmlElement(soapRoot, root)}</soap:Body></soap:Envelope>`
    };
}

export async function submitSoapForm(baseUrl: string | undefined, request: RjsfSoapRequest): Promise<string> {
    let response: Response;
    try {
        response = await fetch(joinUrl(baseUrl, request.url), {
            method: "POST",
            credentials: "include",
            headers: { "Content-Type": "text/xml; charset=utf-8" },
            body: request.body
        });
    } catch (e) {
        throw new RjsfFetchError("network", (e as Error)?.message ?? String(e));
    }
    if (response.status === 401 || response.status === 403) {
        throw new RjsfFetchError("unauthorized", response.statusText, response.status);
    }
    const text = await response.text();
    //  SOAP faults may carry an error status, but their envelope is still the response to show
    if (!response.ok && !parseXml(text)) {
        throw new RjsfFetchError("http", `${response.status} ${response.statusText}`, response.status);
    }
    return text;
}

function parseXml(text: string): Document | undefined {
    if (!text) return undefined;
    const doc = new DOMParser().parseFromString(text, "text/xml");
    return doc.getElementsByTagName("parsererror").length ? undefined : doc;
}

// JSON.parse rounds integer literals beyond 2^53; refuse them rather than silently altering data.
function assertSafeJsonIntegers(text: string) {
    const re = /"(?:[^"\\]|\\.)*"|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g;
    for (const match of text.matchAll(re)) {
        const token = match[0];
        if (token[0] !== "\"" && isUnsafeIntegerToken(token)) {
            throw new Error(`Integer ${token} cannot be represented exactly; edit it in the JSON/SOAP editor and submit directly`);
        }
    }
}

function isUnsafeIntegerToken(token: string): boolean {
    const match = /^-?(\d+)(?:\.(\d+))?(?:[eE]([+-]?\d+))?$/.exec(token);
    if (!match) return false;
    const digits = (match[1] + (match[2] ?? "")).replace(/^0+/, "");
    if (!digits) return false;

    const exponent = Number(match[3] ?? 0);
    if (!Number.isFinite(exponent)) return exponent > 0;
    const decimalPlaces = (match[2]?.length ?? 0) - exponent;
    let integerDigits = digits;
    if (decimalPlaces > 0) {
        if (decimalPlaces > digits.length || /[^0]/.test(digits.slice(-decimalPlaces))) return false;
        integerDigits = digits.slice(0, -decimalPlaces);
    } else if (decimalPlaces < 0) {
        const trailingZeros = -decimalPlaces;
        if (digits.length + trailingZeros > 16) return true;
        integerDigits += "0".repeat(trailingZeros);
    }

    return integerDigits.length > 16 || BigInt(integerDigits || "0") > BigInt(Number.MAX_SAFE_INTEGER);
}

function restToFormData(value: unknown, schema: any, rootSchema: any): unknown {
    schema = resolveRef(schema, rootSchema);
    if (value === undefined || value === null || !schema) return value;
    if (schema.type === "array") {
        const itemSchema = schema.items;
        if (Array.isArray(value)) return value.map(item => restToFormData(item, itemSchema, rootSchema));
        if (typeof value === "string") {
            return value.split(/\r\n|\r|\n/).filter(item => item.length).map(item => restToFormData(item, itemSchema, rootSchema));
        }
        if (typeof value === "object") {
            const indices = Object.keys(value).filter(key => /^(0|[1-9]\d*)$/.test(key));
            indices.sort((left, right) => left.length - right.length || left.localeCompare(right));
            return indices.map(key => restToFormData(value[key], itemSchema, rootSchema));
        }
    }
    if (schema.type === "object") {
        const properties = schema.properties ?? {};
        const arrayProperties = Object.entries<any>(properties).filter(([, property]) => resolveRef(property, rootSchema)?.type === "array");
        const indexedArray = Array.isArray(value) || (typeof value === "object" &&
            Object.keys(value).every(key => key === "itemcount" || /^(0|[1-9]\d*)$/.test(key)));
        if (arrayProperties.length === 1 && Object.keys(properties).length === 1 && indexedArray) {
            const [name, property] = arrayProperties[0];
            return { [name]: restToFormData(value, property, rootSchema) };
        }
    }
    if (typeof value === "string") {
        if (schema.type === "integer" && isUnsafeIntegerToken(value.trim())) {
            throw new Error(`Integer ${value} cannot be represented exactly; edit it in the JSON/SOAP editor and submit directly`);
        }
        // ESP sends primitive arrays as newline separated values, optionally under a single wrapper property.
        const wrapped = schema.type === "object" && Object.entries<any>(schema.properties ?? {}).filter(([, property]) => resolveRef(property, rootSchema)?.type === "array");
        if (wrapped && wrapped.length === 1 && Object.keys(schema.properties ?? {}).length === 1) return { [wrapped[0][0]]: restToFormData(value, wrapped[0][1], rootSchema) };
        return value;
    }
    if (Array.isArray(value)) return value.map(item => restToFormData(item, schema.items, rootSchema));
    if (typeof value === "object") {
        const entries = Object.entries(value);
        const properties = getObjectProperties(schema, new Set(entries.map(([key]) => key)), rootSchema);
        return Object.fromEntries(entries.map(([key, child]) => [key, schema.type === "array" ? restToFormData(child, schema.items, rootSchema) : restToFormData(child, properties[key], rootSchema)]));
    }
    return value;
}

export function buildRestRequest(baseUrl: string | undefined, envelope: RjsfEnvelope, data: object, version?: string): string {
    return buildRestRequestUrl(baseUrl, envelope, { [envelope.requestRoot || envelope.method || "request"]: data }, version);
}

function isRestRequestPath(path: string, schema: RJSFSchema, rootSchema: RJSFSchema): boolean {
    const segments = path.replace(/^\./, "").split(".");
    let current: RJSFSchema | boolean = schema;
    for (let index = 0; index < segments.length;) {
        const segment = segments[index];
        const resolved: RJSFSchema = resolveRef(current, rootSchema) ?? {};
        if (resolved.type === "object" || resolved.oneOf) {
            const properties = getObjectProperties(resolved, new Set([segment]), rootSchema);
            if (Object.hasOwn(properties, segment)) {
                current = properties[segment];
                ++index;
                continue;
            }
            const arrayProperties = Object.entries(properties).filter(([, property]) =>
                typeof property === "object" && resolveRef(property, rootSchema)?.type === "array");
            if (Object.keys(properties).length !== 1 || arrayProperties.length !== 1 ||
                (segment !== "itemcount" && !/^(0|[1-9]\d*)$/.test(segment))) return false;
            current = arrayProperties[0][1];
        } else {
            if (resolved.type !== "array") return false;
            if (segment !== "itemcount") {
                if (!/^(0|[1-9]\d*)$/.test(segment)) return false;
                current = Array.isArray(resolved.items) ? resolved.items[Number(segment)] : resolved.items ?? {};
            }
            ++index;
        }
    }

    const resolved: RJSFSchema = resolveRef(current, rootSchema) ?? {};
    if (resolved.type === "object" || resolved.oneOf) {
        const properties = getObjectProperties(resolved, new Set(), rootSchema);
        const arrayProperties = Object.entries(properties).filter(([, property]) =>
            typeof property === "object" && resolveRef(property, rootSchema)?.type === "array");
        return Object.keys(properties).length === 1 && arrayProperties.length === 1;
    }
    return true;
}

export function parseRequestEditor(text: string, format: "json" | "soap" | "rest", envelope: RjsfEnvelope, lossless = false): Record<string, unknown> {
    const rootName = envelope.requestRoot || envelope.method || "request";
    if (format === "rest") {
        let url: URL;
        try {
            url = new URL(text.trim(), typeof window !== "undefined" ? window.location.href : undefined);
        } catch {
            throw new Error("Invalid REST request URL");
        }
        const params: Record<string, string> = {};
        for (const [key, value] of url.searchParams) {
            if (!isRestRequestPath(key, envelope.schema, envelope.schema)) continue;
            params[key.startsWith(".") ? key : "." + key] = value;
        }
        const { formData } = parseDottedParams(params);
        const typed = restToFormData(formData, envelope.schema, envelope.schema);
        return coerceToSchema(typed, envelope.schema) as Record<string, unknown>;
    }
    if (format === "json") {
        if (lossless) assertSafeJsonIntegers(text);
        const body: unknown = JSON.parse(text);
        if (!body || typeof body !== "object" || Array.isArray(body) || Object.keys(body).length !== 1 ||
            !(rootName in body)) throw new Error(`Expected a JSON request containing "${rootName}"`);
        const root: unknown = body[rootName];
        if (!root || typeof root !== "object" || Array.isArray(root)) throw new Error("Request data must be an object");
        return Object.fromEntries(Object.entries(root));
    }
    const doc = parseXml(text);
    if (!doc) throw new Error("Invalid SOAP XML");
    if (doc.doctype) throw new Error("SOAP requests cannot contain a document type declaration");
    const soap = doc.documentElement;
    const body = Array.from(soap.children).find(child => child.localName === "Body" && child.namespaceURI === SOAP_ENV_NS);
    const root = body?.children[0];
    const soapRoot = envelope.soapRoot || rootName;
    if (soap.localName !== "Envelope" || soap.namespaceURI !== SOAP_ENV_NS || body?.children.length !== 1 || root?.localName !== soapRoot) {
        throw new Error(`Expected a SOAP envelope containing "${soapRoot}"`);
    }
    if (envelope.operationNamespace && root.namespaceURI !== envelope.operationNamespace) {
        throw new Error(`Expected SOAP operation namespace "${envelope.operationNamespace}"`);
    }
    const visit = (element: Element, fieldSchema: RJSFSchema): unknown => {
        const resolved: RJSFSchema = resolveRef(fieldSchema, envelope.schema) ?? {};
        const xsiNamespace = "http://www.w3.org/2001/XMLSchema-instance";
        const nil = element.getAttributeNS(xsiNamespace, "nil");
        if (nil === "true" || nil === "1") return null;
        const attributes = Array.from(element.attributes).filter(attr =>
            attr.namespaceURI !== "http://www.w3.org/2000/xmlns/" && attr.namespaceURI !== xsiNamespace);
        if (resolved.type === "object" || element.children.length || attributes.length) {
            if (Array.from(element.childNodes).some(child => child.nodeType === Node.TEXT_NODE && child.textContent?.trim())) {
                throw new Error(`Mixed XML content is not supported for "${element.localName}"`);
            }
            const result: Record<string, unknown> = Object.create(null);
            for (const attr of attributes) result[`@${attr.localName}`] = attr.value;
            const names = new Set(Array.from(element.children, child => child.localName));
            const properties = getObjectProperties(resolved, names, envelope.schema);
            for (const name of names) {
                const children = Array.from(element.children).filter(child => child.localName === name);
                const property = properties[name];
                const childSchema: RJSFSchema = typeof property === "object" ? resolveRef(property, envelope.schema) : {};
                if (childSchema.type === "array") {
                    const item = childSchema.items;
                    result[name] = children.map(child => visit(child, typeof item === "object" && !Array.isArray(item) ? item : {}));
                } else {
                    if (children.length !== 1) throw new Error(`Repeated non-array field "${name}"`);
                    result[name] = visit(children[0], childSchema);
                }
            }
            return result;
        }
        const value = element.textContent ?? "";
        if (resolved.type === "boolean") {
            if (value === "true" || value === "1") return true;
            if (value === "false" || value === "0") return false;
            throw new Error(`Invalid boolean value for "${element.localName}"`);
        }
        if (resolved.type === "integer" || resolved.type === "number") {
            const number = Number(value);
            if (!value.trim() || !Number.isFinite(number) || (resolved.type === "integer" && !Number.isInteger(number))) {
                throw new Error(`Invalid numeric value for "${element.localName}"`);
            }
            return number;
        }
        return value;
    };
    const result = visit(root, envelope.schema);
    if (!result || typeof result !== "object" || Array.isArray(result)) throw new Error("Request data must be an object");
    return Object.fromEntries(Object.entries(result));
}

export function formatXml(text: string, expandEmptyElements = false): string {
    const doc = parseXml(text);
    if (!doc) return text;
    const lines: string[] = [];
    const visit = (node: Element, depth: number) => {
        const indent = "    ".repeat(depth);
        const attrs = Array.from(node.attributes).map(a => ` ${a.name}="${escapeXml(a.value)}"`).join("");
        const children = Array.from(node.childNodes).filter(child => child.nodeType === Node.ELEMENT_NODE ||
            (node.children.length === 0 ? child.textContent !== "" : (child.textContent ?? "").trim() !== ""));
        if (children.length === 0) {
            lines.push(expandEmptyElements ?
                `${indent}<${node.nodeName}${attrs}></${node.nodeName}>` :
                `${indent}<${node.nodeName}${attrs}/>`);
        } else if (children.every(child => child.nodeType !== Node.ELEMENT_NODE)) {
            lines.push(`${indent}<${node.nodeName}${attrs}>${escapeXml(node.textContent ?? "")}</${node.nodeName}>`);
        } else {
            lines.push(`${indent}<${node.nodeName}${attrs}>`);
            children.forEach(child => {
                if (child.nodeType === Node.ELEMENT_NODE) {
                    visit(child as Element, depth + 1);
                } else {
                    lines.push(`${indent}    ${escapeXml((child.textContent ?? "").trim())}`);
                }
            });
            lines.push(`${indent}</${node.nodeName}>`);
        }
    };
    visit(doc.documentElement, 0);
    return `<?xml version="1.0" encoding="UTF-8"?>\n${lines.join("\n")}`;
}

function childText(element: Element, name: string): string | undefined {
    const child = Array.from(element.children).find(c => c.localName === name);
    return child?.textContent ?? undefined;
}

export function findXmlExceptions(text?: string): RjsfException[] {
    const doc = text ? parseXml(text) : undefined;
    if (!doc) return [];
    const retVal: RjsfException[] = [];
    for (const element of Array.from(doc.getElementsByTagName("*"))) {
        if (element.localName === "Exception") {
            retVal.push({ Code: childText(element, "Code"), Message: childText(element, "Message"), Source: childText(element, "Source") });
        } else if (element.localName === "Fault") {
            retVal.push({ Code: childText(element, "faultcode"), Message: childText(element, "faultstring") });
        }
    }
    return retVal;
}

//  Mirrors the ".Field.Sub=value" URL parameter convention used by the legacy ESP forms
const MAX_DOTTED_ARRAY_LENGTH = 10000;

export function parseDottedParams(params: { [key: string]: any } = {}): { formData: object, hasValues: boolean } {
    const formData: any = {};
    let hasValues = false;
    for (const key in params) {
        if (!key.startsWith(".") || key.length < 2) continue;
        const path = key.substring(1).split(".").filter(p => p.length);
        if (!path.length) continue;
        if (path.some(segment => segment === "__proto__" || segment === "constructor" || segment === "prototype")) {
            throw new Error("Unsafe dotted parameter path");
        }
        let node = formData;
        path.forEach((segment, idx) => {
            const isLast = idx === path.length - 1;
            const nextIsIndex = !isLast && /^\d+$/.test(path[idx + 1]);
            if (Array.isArray(node) && segment === "length") {
                throw new Error("Unsafe dotted parameter path");
            }
            const arrayIndex = /^\d+$/.test(segment) && Array.isArray(node) ? Number(segment) : undefined;
            if (arrayIndex !== undefined && (!Number.isSafeInteger(arrayIndex) || arrayIndex >= MAX_DOTTED_ARRAY_LENGTH)) {
                throw new Error("Dotted parameter array index exceeds the supported limit");
            }
            const slot = arrayIndex ?? segment;
            if (isLast) {
                node[slot] = params[key];
            } else {
                if (!Object.hasOwn(node, slot) || node[slot] === undefined || typeof node[slot] !== "object") {
                    node[slot] = nextIsIndex ? [] : {};
                }
                node = node[slot];
            }
        });
        hasValues = true;
    }
    return { formData, hasValues };
}

function resolveRef(schema: any, rootSchema: any): any {
    let retVal = schema;
    for (let i = 0; i < 32 && retVal?.$ref?.startsWith("#/definitions/"); ++i) {
        retVal = rootSchema?.definitions?.[retVal.$ref.substring("#/definitions/".length)];
    }
    return retVal;
}

function getObjectProperties(schema: RJSFSchema, keys: Set<string>, rootSchema: RJSFSchema, depth = 0): Record<string, RJSFSchema | boolean> {
    const resolved: RJSFSchema = resolveRef(schema, rootSchema) ?? {};
    const properties: Record<string, RJSFSchema | boolean> = { ...(resolved.properties ?? {}) };
    if (depth >= 32 || !Array.isArray(resolved.oneOf)) return properties;

    let bestProperties: Record<string, RJSFSchema | boolean> | undefined;
    let bestScore: number[] | undefined;
    for (const branch of resolved.oneOf) {
        const branchSchema: RJSFSchema = resolveRef(branch, rootSchema) ?? {};
        const branchProperties = getObjectProperties(branchSchema, keys, rootSchema, depth + 1);
        const matches = Object.keys(branchProperties).filter(key => keys.has(key)).length;
        if (!matches) continue;

        const required = Array.isArray(branchSchema.required) ? branchSchema.required : [];
        const matchedRequired = required.filter(key => keys.has(key)).length;
        const score = [matchedRequired === required.length ? 1 : 0, matches, matchedRequired];
        const isBetter = !bestScore || score[0] > bestScore[0] ||
            (score[0] === bestScore[0] && (score[1] > bestScore[1] ||
                (score[1] === bestScore[1] && score[2] > bestScore[2])));
        if (isBetter) {
            bestProperties = branchProperties;
            bestScore = score;
        }
    }
    if (bestProperties) Object.assign(properties, bestProperties);
    return properties;
}

export function rehydrateDataUrls(value: unknown, schema: RJSFSchema, rootSchema: RJSFSchema = schema, existing?: unknown): unknown {
    const resolved = resolveRef(schema, rootSchema) ?? {};
    if (typeof value === "string" && resolved.format === "data-url") {
        if (/^data:/i.test(value)) return value;
        if (typeof existing === "string") {
            const existingHeader = existing.match(/^(data:[^,]*;base64,)/i)?.[1];
            const existingValue = existingHeader ? existing.slice(existingHeader.length) : undefined;
            if (existingValue === value) return existing;
            if (existingHeader) return existingHeader + value;
        }
        const mediaType = resolved.contentMediaType ?? "application/octet-stream";
        return `data:${mediaType};base64,${value}`;
    }
    if (Array.isArray(value)) {
        const items = resolved.items;
        return value.map((item, index) => {
            const itemSchema = Array.isArray(items) ? items[index] : items;
            const oldItems = Array.isArray(existing) ? existing : [];
            return rehydrateDataUrls(item, typeof itemSchema === "object" ? itemSchema : {}, rootSchema, oldItems[index]);
        });
    }
    if (value && typeof value === "object") {
        const values = value as Record<string, unknown>;
        const oldValues = existing && typeof existing === "object" && !Array.isArray(existing) ? existing as Record<string, unknown> : {};
        const properties = getObjectProperties(resolved, new Set(Object.keys(values)), rootSchema);
        const result: Record<string, unknown> = {};
        for (const [key, child] of Object.entries(values)) {
            const property = properties[key];
            result[key] = rehydrateDataUrls(child, typeof property === "object" ? property : {}, rootSchema, oldValues[key]);
        }
        return result;
    }
    return value;
}

//  URL parameters are always strings - convert them to the types expected by the schema
export function coerceToSchema(value: any, schema: any, rootSchema: any = schema): any {
    schema = resolveRef(schema, rootSchema);
    if (value === undefined || value === null || !schema) return value;
    const itemArray = schema.type === "object" ? resolveRef(schema.properties?.Item, rootSchema) : undefined;
    if (itemArray?.type === "array" && (typeof value === "string" || Array.isArray(value))) {
        const items = typeof value === "string" ? value.split(/\r\n|\r|\n/).filter(item => item.length > 0) : value;
        return { Item: coerceToSchema(items, schema.properties.Item, rootSchema) };
    }
    if (typeof value === "object" && !Array.isArray(value) && (schema.type === "object" || Array.isArray(schema.oneOf))) {
        const properties = getObjectProperties(schema, new Set(Object.keys(value)), rootSchema);
        const retVal: Record<string, unknown> = {};
        for (const key of Object.keys(value)) {
            retVal[key] = coerceToSchema(value[key], properties[key], rootSchema);
        }
        return retVal;
    }
    switch (schema.type) {
        case "integer":
        case "number": {
            if (typeof value !== "string" || value.trim() === "") return value;
            const num = Number(value);
            return isNaN(num) ? value : num;
        }
        case "boolean":
            if (typeof value !== "string") return value;
            return ["1", "true", "on", "yes"].includes(value.toLowerCase());
        case "array": {
            const indices = Object.keys(value ?? {}).filter(key => /^(0|[1-9]\d*)$/.test(key));
            indices.sort((left, right) => left.length - right.length || left.localeCompare(right));
            return indices.map(key => coerceToSchema(value[key], schema.items, rootSchema));
        }
    }
    return value;
}

export function stripDefaults<T>(schema: T): T {
    const schemaMaps = new Set(["properties", "patternProperties", "definitions", "$defs", "dependentSchemas"]);
    const schemaArrays = new Set(["allOf", "anyOf", "oneOf", "prefixItems"]);
    const schemaKeywords = new Set([
        "items", "additionalItems", "contains", "not", "if", "then", "else", "additionalProperties",
        "propertyNames", "unevaluatedItems", "unevaluatedProperties", "contentSchema"
    ]);
    const stripSchema = (node: any): any => {
        if (Array.isArray(node)) return node.map(stripSchema);
        if (!node || typeof node !== "object") return node;

        const retVal: Record<string, unknown> = {};
        const keepNumericStringDefault = Object.getOwnPropertyDescriptor(node, "x-hpcc-numeric-string")?.value === true;
        for (const [key, value] of Object.entries(node)) {
            if (key === "default" && !keepNumericStringDefault) continue;
            if (schemaMaps.has(key)) {
                retVal[key] = value && typeof value === "object" && !Array.isArray(value) ?
                    Object.fromEntries(Object.entries(value).map(([name, child]) => [name, stripSchema(child)])) : value;
            } else if (schemaArrays.has(key) || schemaKeywords.has(key)) {
                retVal[key] = stripSchema(value);
            } else {
                retVal[key] = value;
            }
        }
        return retVal;
    };
    return stripSchema(schema) as T;
}

export interface RjsfException {
    Code?: number | string;
    Message?: string;
    Source?: string;
}

export function findExceptions(response: any): RjsfException[] {
    const retVal: RjsfException[] = [];
    const visit = (node: any, depth: number) => {
        if (!node || typeof node !== "object" || depth > 6) return;
        if (Array.isArray(node)) {
            node.forEach(n => visit(n, depth + 1));
            return;
        }
        for (const key in node) {
            if (key === "Exceptions") {
                const exceptions = node[key]?.Exception;
                (Array.isArray(exceptions) ? exceptions : exceptions ? [exceptions] : []).forEach(e => retVal.push(e));
            } else if (key === "Exception" && node[key]?.Message !== undefined) {
                retVal.push(node[key]);
            } else {
                visit(node[key], depth + 1);
            }
        }
    };
    visit(response, 0);
    return retVal;
}

export interface RjsfDataset {
    name: string;
    rows: object[];
}

export function findDatasets(response: any): RjsfDataset[] {
    const retVal: RjsfDataset[] = [];
    if (!response || typeof response !== "object") return retVal;
    for (const responseKey in response) {
        const results = response[responseKey]?.Results;
        if (!results || typeof results !== "object") continue;
        for (const name in results) {
            if (name === "Exceptions") continue;
            const row = results[name]?.Row;
            if (row !== undefined) {
                retVal.push({ name, rows: Array.isArray(row) ? row : [row] });
            }
        }
    }
    return retVal;
}
