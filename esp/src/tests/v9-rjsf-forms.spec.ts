import { Buffer } from "node:buffer";
import { createSchemaUtils } from "@rjsf/utils";
import type { RJSFSchema } from "@rjsf/utils";
import validator from "@rjsf/validator-ajv8";
import { test, expect, clickTab } from "./fixtures";
import type { Page } from "@playwright/test";
import {
    buildRestRequestUrl,
    buildSoapRequest,
    buildSubmitRequest,
    coerceToSchema,
    espEnvelopeUrl,
    parseDottedParams,
    parseRequestEditor,
    prepareRjsfData,
    rehydrateDataUrls,
    RjsfEnvelope,
    rjsfOptionsFromUrl,
    rjsfServiceUrl,
    stripDefaults
} from "../src-react/comms/rjsf";

async function editorValue(page: Page, tab: string): Promise<string> {
    return page.getByRole("tabpanel", { name: tab, exact: true }).locator(".CodeMirror:visible").evaluate(element =>
        (element as HTMLElement & { CodeMirror: { getValue(): string } }).CodeMirror.getValue()
    );
}

test.describe("V9 React Service Forms", () => {
    test("Binary request serialization strips file metadata without changing widget values", () => {
        const envelope: RjsfEnvelope = {
            service: "WsFileIO", method: "WriteFileData", submit: { url: "/WsFileIO/WriteFileData.json" },
            schema: {
                type: "object",
                properties: {
                    Data: { type: "string", format: "data-url" },
                    Text: { type: "string" },
                    Nested: { $ref: "#/definitions/Files" }
                },
                definitions: {
                    Files: { type: "object", properties: { File: { type: "array", items: { $ref: "#/definitions/Binary" } } } },
                    Binary: { type: "string", format: "data-url" }
                }
            }
        };
        const dataUrl = "data:text/plain;name=probe.txt;base64,aGVsbG8=";
        const data = { Data: dataUrl, Text: dataUrl, Nested: { File: [dataUrl, "d29ybGQ=", "data:;base64,"] } };
        expect(buildSubmitRequest(envelope, data).body).toEqual({
            WriteFileData: { Data: "aGVsbG8=", Text: dataUrl, Nested: { File: ["aGVsbG8=", "d29ybGQ=", ""] } }
        });

        const soap = buildSoapRequest(envelope, data);
        expect(soap.body).toContain("<Data>aGVsbG8=</Data>");
        expect(soap.body).toContain(`<Text>${dataUrl}</Text>`);
        expect(soap.body).toContain("<File>aGVsbG8=</File><File>d29ybGQ=</File><File></File>");
        expect(data.Data).toBe(dataUrl);
        expect(data.Nested.File[0]).toBe(dataUrl);
    });

    test("Binary URL prefills are rehydrated to file-widget data URLs", () => {
        const schema: RJSFSchema = {
            type: "object",
            properties: { Data: { type: "string", format: "data-url" } }
        };
        const prefills = parseDottedParams({ ".Data": "aGVsbG8=" });
        const formData = rehydrateDataUrls(coerceToSchema(prefills.formData, schema), schema);
        expect(formData).toEqual({ Data: "data:application/octet-stream;base64,aGVsbG8=" });
    });

    test("Edited binary requests rehydrate data URLs and retain file metadata", () => {
        const schema: RJSFSchema = {
            type: "object",
            properties: {
                Data: { type: "string", format: "data-url" },
                Nested: { type: "object", properties: { Files: { type: "array", items: { type: "string", format: "data-url" } } } }
            }
        };
        const previous = {
            Data: "data:text/plain;name=probe.txt;base64,aGVsbG8=",
            Nested: { Files: ["data:application/pdf;name=report.pdf;base64,cGRm"] }
        };
        expect(rehydrateDataUrls({ Data: "aGVsbG8=", Nested: { Files: ["bmV3"] } }, schema, schema, previous)).toEqual({
            Data: previous.Data,
            Nested: { Files: ["data:application/pdf;name=report.pdf;base64,bmV3"] }
        });
    });

    test("ESDL options are retained in envelope and submission URLs", () => {
        const options = rjsfOptionsFromUrl(new URL("http://localhost/WsWorkunits/WUQuery?ver_=2.12&include_jsonreqs_&custom=enabled&form&json&.Owner=me"));
        expect([...options]).toEqual([["ver_", "2.12"], ["include_jsonreqs_", ""], ["custom", "enabled"]]);
        const envelopeUrl = new URL(espEnvelopeUrl("WsWorkunits", "WUQuery", undefined, options), "http://localhost");
        expect(envelopeUrl.searchParams.get("include_jsonreqs_")).toBe("");
        expect(envelopeUrl.searchParams.get("custom")).toBe("enabled");
        expect(envelopeUrl.searchParams.has("form")).toBe(false);
    });

    test("Switching services uses the destination default version and preserves other options", () => {
        const url = new URL(rjsfServiceUrl(
            { name: "WsSMC", port: 8010, protocol: "http", publicOrigin: "http://localhost:8080" },
            new URL("http://localhost:8010/WsWorkunits/WUDetails?ver_=2.12&include_jsonreqs_&custom=enabled&form")
        ));
        expect(url.origin).toBe("http://localhost:8080");
        expect(url.pathname).toBe("/WsSMC/");
        expect(url.searchParams.has("ver_")).toBe(false);
        expect(url.searchParams.has("include_jsonreqs_")).toBe(true);
        expect(url.searchParams.get("custom")).toBe("enabled");
        expect(url.searchParams.has("form")).toBe(true);
    });

    test("Dotted parameters reject prototype paths and preserve ordinary prefills", () => {
        const prototype = Object.prototype as Record<string, unknown>;
        const before = prototype.rjsfPrototypeProbe;
        try {
            for (const path of [".__proto__.rjsfPrototypeProbe", ".Nested.__proto__.rjsfPrototypeProbe", ".constructor.prototype.rjsfPrototypeProbe"]) {
                expect(() => parseDottedParams({ [path]: "polluted" })).toThrow("Unsafe dotted parameter path");
            }
            expect(parseDottedParams({
                ".Owner": "safe",
                ".Rows.0.Label": "first",
                ".toString.Label": "own property"
            })).toEqual({
                hasValues: true,
                formData: { Owner: "safe", Rows: [{ Label: "first" }], toString: { Label: "own property" } }
            });
            expect(prototype.rjsfPrototypeProbe).toBe(before);
        } finally {
            if (before === undefined) delete prototype.rjsfPrototypeProbe;
            else prototype.rjsfPrototypeProbe = before;
        }
    });

    test("64-bit integer fields default to lossless numeric strings", () => {
        const schema: RJSFSchema = {
            type: "object",
            properties: {
                PageEndAt: { type: "string", pattern: "^[+-]?[0-9]+$", "x-hpcc-numeric-string": true, default: "0" },
                CacheHint: { type: "string", pattern: "^[+-]?[0-9]+$", "x-hpcc-numeric-string": true, default: "0" },
                Ordinary: { type: "string", default: "legacy" }
            }
        };
        const prefilledSchema = stripDefaults(schema);
        expect(prefilledSchema).toEqual({
            type: "object",
            properties: {
                PageEndAt: { type: "string", pattern: "^[+-]?[0-9]+$", "x-hpcc-numeric-string": true, default: "0" },
                CacheHint: { type: "string", pattern: "^[+-]?[0-9]+$", "x-hpcc-numeric-string": true, default: "0" },
                Ordinary: { type: "string" }
            }
        });
        const data = createSchemaUtils(validator, prefilledSchema).getDefaultFormState(prefilledSchema, { PageEndAt: "9007199254740993" });
        expect(data).toEqual({ PageEndAt: "9007199254740993", CacheHint: "0" });
    });

    test("Sparse arrays and oneOf prefills serialize as REST parameters", () => {
        const choiceSchema: RJSFSchema = {
            type: "object",
            oneOf: [
                { properties: { ById: { type: "integer" } }, required: ["ById"] },
                { properties: { ByName: { type: "string" } }, required: ["ByName"] }
            ]
        };
        expect(coerceToSchema({ ById: "42" }, choiceSchema)).toEqual({ ById: 42 });

        const arraySchema: RJSFSchema = {
            type: "object",
            oneOf: [{
                properties: {
                    States: {
                        type: "object",
                        properties: { State: { type: "array", items: { type: "string", enum: ["CA", "NY"] } } }
                    }
                },
                required: ["States"]
            }]
        };
        const sparse = parseDottedParams({ ".Rows.9999.Label": "last" });
        const rowsSchema: RJSFSchema = {
            type: "object",
            properties: { Rows: { type: "array", items: { type: "object", properties: { Label: { type: "string" } } } } }
        };
        expect(coerceToSchema(sparse.formData, rowsSchema)).toEqual({ Rows: [{ Label: "last" }] });
        expect(coerceToSchema(parseDottedParams({ ".Rows.itemcount": "1" }).formData, rowsSchema)).toEqual({ Rows: [] });

        const envelope: RjsfEnvelope = {
            service: "WsWorkunits", method: "WUQuery", requestRoot: "WUQuery",
            submit: { url: "/WsWorkunits/WUQuery.json" }, schema: arraySchema
        };
        const url = new URL(buildRestRequestUrl("http://localhost", envelope, { WUQuery: { States: { State: ["CA", "NY"] } } }));
        expect(url.searchParams.get("States.State.itemcount")).toBe("2");
        expect(url.searchParams.get("States.State.0")).toBe("CA");
        expect(url.searchParams.get("States.State.1")).toBe("NY");
    });

    test("REST requests round-trip through the request editor parser", () => {
        const schema: RJSFSchema = {
            type: "object",
            properties: {
                Count: { type: "integer" },
                Big: { type: "integer" },
                Name: { type: "string" },
                custom: { type: "string" },
                Group: { type: "object", properties: {
                    Values: { type: "array", items: { type: "string" } },
                    Enabled: { type: "boolean" }
                } },
                States: { type: "object", properties: { State: { type: "array", items: { type: "string" } } } },
                Values: { type: "array", items: { type: "string" } },
                ScopeFilter: { type: "object", properties: {
                    Scopes: { type: "object", properties: { Scope: { type: "array", items: { type: "string" } } } }
                } }
            }
        };
        const envelope: RjsfEnvelope = {
            service: "Svc", method: "M", requestRoot: "M", submit: { url: "/Svc/M.json" }, schema
        };
        const data = {
            Count: 3, Name: "a b", States: { State: ["CA", "NY"] },
            Values: ["a\nb", "", "c"], ScopeFilter: { Scopes: { Scope: ["graph1"] } }
        };
        const url = buildRestRequestUrl("http://localhost", envelope, { M: data }, "1.0");
        expect(parseRequestEditor(url, "rest", envelope)).toEqual(data);
        const params = new URL(url).searchParams;
        expect(params.get("Values.itemcount")).toBe("3");
        expect(params.get("Values.0")).toBe("a\nb");
        expect(params.get("Values.1")).toBe("");
        expect(params.get("ScopeFilter.Scopes")).toBe("graph1");
        const groupUrl = new URL(buildRestRequestUrl("http://localhost", envelope, {
            M: { Group: { Values: ["a"] } }
        }));
        expect(groupUrl.searchParams.get("Group.Values")).toBe("a");
        expect(groupUrl.searchParams.has("Group")).toBe(false);
        for (const indexedScope of ["ScopeFilter.Scopes.0=graph1", "ScopeFilter.Scopes.itemcount=1&ScopeFilter.Scopes.0=graph1"]) {
            expect(parseRequestEditor(`http://localhost/Svc/M.json?${indexedScope}`, "rest", envelope))
                .toMatchObject({ ScopeFilter: { Scopes: { Scope: ["graph1"] } } });
        }
        expect(() => parseRequestEditor("http://localhost/Svc/M.json?Big=9007199254740993", "rest", envelope)).toThrow("cannot be represented exactly");

        const optionsEnvelope = {
            ...envelope,
            submit: { url: "/Svc/M.json?include_jsonreqs_&custom=endpoint&feature=enabled" }
        };
        const optionsUrl = buildRestRequestUrl("http://localhost", optionsEnvelope, { M: { Count: 3, custom: "request" } });
        expect(parseRequestEditor(optionsUrl, "rest", optionsEnvelope)).toEqual({ Count: 3, custom: "request" });
    });

    test("Lossless JSON import rejects unsafe integers in decimal and exponent notation", () => {
        const envelope: RjsfEnvelope = {
            service: "Svc", method: "M", requestRoot: "M", submit: { url: "/Svc/M.json" },
            schema: { type: "object", properties: { Big: { type: "integer" } } }
        };
        for (const token of ["9007199254740993", "9007199254740993.0", "9007199254740993e0"]) {
            expect(() => parseRequestEditor(`{"M":{"Big":${token}}}`, "json", envelope, true))
                .toThrow("cannot be represented exactly");
        }
        expect(parseRequestEditor('{"M":{"Big":9007199254740991.0}}', "json", envelope, true))
            .toEqual({ Big: 9007199254740991 });
    });

    test("Dotted parameters reject oversized array indices", () => {
        for (const index of [10000, 4294967294]) {
            expect(() => parseDottedParams({ [`.Rows.${index}.Label`]: "last" })).toThrow("Dotted parameter array index exceeds the supported limit");
        }
        expect(() => parseDottedParams({
            ".Unknown.0.Label": "first",
            ".Unknown.length": "4294967295"
        })).toThrow("Unsafe dotted parameter path");
    });

    test("Legacy string-array prefills and REST parameters use ESP array wrappers", () => {
        const schema: RJSFSchema = {
            type: "object",
            properties: {
                Wuids: { type: "object", properties: { Item: { type: "array", items: { type: "string" } } } }
            }
        };
        expect(coerceToSchema(parseDottedParams({ ".Wuids": "W20261111-000000\nW20261111-000001" }).formData, schema))
            .toEqual({ Wuids: { Item: ["W20261111-000000", "W20261111-000001"] } });
        expect(coerceToSchema(parseDottedParams({
            ".Wuids.0": "W20261111-000000",
            ".Wuids.1": "W20261111-000001"
        }).formData, schema)).toEqual({ Wuids: { Item: ["W20261111-000000", "W20261111-000001"] } });

        const envelope: RjsfEnvelope = {
            service: "WsWorkunits", method: "WUAbort", requestRoot: "WUAbort",
            submit: { url: "/WsWorkunits/WUAbort.json" }, schema
        };
        const url = new URL(buildRestRequestUrl("http://localhost", envelope, {
            WUAbort: { Wuids: { Item: ["W20261111-000000", "W20261111-000001"] } }
        }));
        expect(url.searchParams.get("Wuids")).toBe("W20261111-000000\nW20261111-000001");
        expect(url.searchParams.has("Wuids.itemcount")).toBe(false);
    });

    test("Default stripping preserves property and definition names and enum literals", () => {
        const schema: RJSFSchema = {
            type: "object",
            properties: { default: { type: "string", default: "value" } },
            definitions: {
                default: { type: "object", properties: { default: { type: "string", default: "nested" } } }
            },
            enum: [{ default: "literal" }],
            const: { default: "literal" }
        };
        expect(stripDefaults(schema)).toEqual({
            type: "object",
            properties: { default: { type: "string" } },
            definitions: { default: { type: "object", properties: { default: { type: "string" } } } },
            enum: [{ default: "literal" }],
            const: { default: "literal" }
        });
    });

    test("SOAP serialization resolves choice schemas and keeps request roots distinct", () => {
        const envelope: RjsfEnvelope = {
            service: "DynamicService", method: "Ping", requestRoot: "DynamicServicePingRequest", soapRoot: "PingRequest",
            operationNamespace: "urn:example:dynamic",
            submit: { url: "/DynamicService/Ping.json" },
            schema: {
                type: "object",
                oneOf: [
                    { properties: { Count: { type: "integer" }, Flags: { type: "array", items: { type: "boolean" } } }, required: ["Count"] },
                    { properties: { Data: { type: "string", format: "data-url" } }, required: ["Data"] }
                ]
            }
        };
        const formData = { Count: 3, Flags: [true, false] };
        expect(buildSubmitRequest(envelope, formData).body).toEqual({ DynamicServicePingRequest: formData });
        expect(buildSoapRequest(envelope, formData).body).toContain('xmlns="urn:example:dynamic"><soap:Body><PingRequest><Count>3</Count><Flags>true</Flags><Flags>false</Flags></PingRequest>');
        expect(buildSubmitRequest(envelope, { Data: "data:application/octet-stream;base64,aGVsbG8=" }).body)
            .toEqual({ DynamicServicePingRequest: { Data: "aGVsbG8=" } });
    });

    test("Request preparation bounds absent recursive objects", () => {
        const schema: RJSFSchema = {
            type: "object",
            properties: { Tree: { $ref: "#/definitions/Node" }, OtherTree: { $ref: "#/definitions/Node" } },
            definitions: {
                Node: { type: "object", properties: { Name: { type: "string" }, Child: { $ref: "#/definitions/Node" } } }
            }
        };
        const utils = createSchemaUtils(validator, schema);
        const prepare = (data: object) => prepareRjsfData(data, schema, [], (field, value) => utils.retrieveSchema(field, value));
        expect(prepare({})).toEqual({ Tree: { Name: "" }, OtherTree: { Name: "" } });
        expect(prepare({ Tree: { Child: { Name: "child" } } })).toEqual({
            Tree: { Name: "", Child: { Name: "child" } }, OtherTree: { Name: "" }
        });
    });

    test("Live ESP returns a usable WUQuery form envelope", async ({ request }) => {
        const response = await request.get("/WsWorkunits/WUQuery?rjsf_");
        expect(response.ok()).toBeTruthy();
        const envelope = await response.json();
        expect(envelope.service).toBe("WsWorkunits");
        expect(envelope.method).toBe("WUQuery");
        expect(envelope.submit.url).toContain("/WsWorkunits/WUQuery.json");
        expect(envelope.operationNamespace).toBe("urn:hpccsystems:ws:wsworkunits");
        expect(envelope.schema.$schema).toBe("http://json-schema.org/draft-07/schema#");
        expect(envelope.schema.type).toBe("object");
        expect(envelope.schema.properties.Wuid.type).toBe("string");
        expect(envelope.schema.properties.PageSize["x-hpcc-numeric-string"]).toBe(true);
    });

    test("Live file form previews JSON and SOAP uploads without writing to the server", async ({ page }) => {
        await page.goto("/WsFileIO/WriteFileData?form");
        await page.locator("#root_Data").setInputFiles({ name: "probe.txt", mimeType: "text/plain", buffer: Buffer.from("hello") });
        await expect(page.locator(".file-info")).toContainText("probe.txt");

        await clickTab(page, "JSON");
        const json = JSON.parse(await editorValue(page, "JSON"));
        expect(json.WriteFileData.Data).toBe("aGVsbG8=");
        await clickTab(page, "SOAP");
        expect(await editorValue(page, "SOAP")).toContain("<Data>aGVsbG8=</Data>");
        expect(await editorValue(page, "SOAP")).not.toContain("data:text/plain");
        await clickTab(page, "Form");
        await expect(page.locator(".file-info")).toContainText("probe.txt");
    });

    test("Edited JSON preserves file details in the live file form", async ({ page }) => {
        await page.goto("/WsFileIO/WriteFileData?form");
        await page.locator("#root_Data").setInputFiles({ name: "probe.txt", mimeType: "text/plain", buffer: Buffer.from("hello") });
        await clickTab(page, "JSON");
        const editor = page.getByRole("tabpanel", { name: "JSON", exact: true }).locator(".CodeMirror:visible");
        await editor.evaluate(element => (element as HTMLElement & { CodeMirror: { setValue(text: string): void } }).CodeMirror.setValue(
            JSON.stringify({ WriteFileData: { Data: "bmV3", DestRelativePath: "probe.txt" } })
        ));
        await clickTab(page, "Form");
        await expect(page.locator(".file-info")).toContainText("probe.txt");
        await expect(page.locator("#root_DestRelativePath")).toHaveValue("probe.txt");
    });

    test("ESDL options flow through live service discovery, schemas, and submissions", async ({ page }) => {
        const requestUrls: string[] = [];
        page.on("request", request => requestUrls.push(request.url()));
        await page.goto("/WsWorkunits/WUQuery?ver_=2.12&form&include_jsonreqs_&custom=enabled&.Owner=nobody_rjsf&.PageSize=1");
        await page.getByRole("button", { name: "Submit", exact: true }).click();
        await expect.poll(() => requestUrls.filter(url => url.includes("include_jsonreqs_") && url.includes("custom=enabled")).length)
            .toBeGreaterThanOrEqual(3);
    });

    test("Form prefills and submits a real WUQuery", async ({ page }) => {
        await page.goto("/WsWorkunits/WUQuery?ver_=2.12&form&.Owner=nobody_rjsf&.PageSize=1");
        await expect(page.getByRole("heading", { name: "WUQuery", exact: true })).toBeVisible();
        await expect(page.locator("#root_Owner")).toHaveValue("nobody_rjsf");
        await expect(page.locator("#root_PageSize")).toHaveValue("1");
        const submitted = page.waitForResponse(response => response.request().method() === "POST" && response.url().includes("/WsWorkunits/WUQuery.json"));
        await page.getByRole("button", { name: "Submit", exact: true }).click();
        const response = await submitted;
        expect(response.ok()).toBeTruthy();
        expect(response.request().postDataJSON().WUQuery).toMatchObject({ Owner: "nobody_rjsf", PageSize: "1" });
        await expect(page.getByRole("region", { name: "Response", exact: true })).toContainText("WUQueryResponse");
    });

    test("Live SOAP and JSON editors synchronize with form values", async ({ page }) => {
        await page.goto("/WsWorkunits/WUQuery?ver_=2.12&form&.Owner=initial_owner&.PageSize=1");
        await page.locator("#root_Owner").fill("from_form");
        await clickTab(page, "SOAP");
        expect(await editorValue(page, "SOAP")).toContain("<Owner>from_form</Owner>");

        const soapEditor = page.getByRole("tabpanel", { name: "SOAP", exact: true }).locator(".CodeMirror:visible");
        await soapEditor.evaluate(element => (element as HTMLElement & { CodeMirror: { setValue(text: string): void } }).CodeMirror.setValue(
            '<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/" xmlns="urn:wrong"><soap:Body><WUQuery><Owner>from_soap</Owner><PageSize>1</PageSize></WUQuery></soap:Body></soap:Envelope>'
        ));
        await clickTab(page, "JSON");
        await expect(page.getByText('Expected SOAP operation namespace "urn:hpccsystems:ws:wsworkunits"')).toBeVisible();

        await soapEditor.evaluate(element => (element as HTMLElement & { CodeMirror: { setValue(text: string): void } }).CodeMirror.setValue(
            '<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/" xmlns="urn:hpccsystems:ws:wsworkunits"><soap:Body><WUQuery><Owner>from_soap</Owner><PageSize>1</PageSize></WUQuery></soap:Body></soap:Envelope>'
        ));
        await clickTab(page, "JSON");
        expect(JSON.parse(await editorValue(page, "JSON")).WUQuery).toMatchObject({ Owner: "from_soap", PageSize: "1" });

        const jsonEditor = page.getByRole("tabpanel", { name: "JSON", exact: true }).locator(".CodeMirror:visible");
        await jsonEditor.evaluate(element => (element as HTMLElement & { CodeMirror: { setValue(text: string): void } }).CodeMirror.setValue(
            JSON.stringify({ WUQuery: { Owner: "from_json", PageSize: "1", Descending: true } })
        ));
        await clickTab(page, "Form");
        await expect(page.locator("#root_Owner")).toHaveValue("from_json");
        await expect(page.getByRole("checkbox", { name: "Descending", exact: true })).toBeChecked();
        await clickTab(page, "SOAP");
        expect(await editorValue(page, "SOAP")).toContain("<Owner>from_json</Owner>");
    });

    test("Submits real JSON and SOAP WUQuery requests", async ({ page }) => {
        await page.goto("/WsWorkunits/WUQuery?ver_=2.12&form&.Owner=nobody_rjsf&.PageSize=1");
        const jsonResponse = page.waitForResponse(response => response.request().method() === "POST" && response.url().includes("/WsWorkunits/WUQuery.json"));
        await page.getByRole("button", { name: "Submit", exact: true }).click();
        expect((await jsonResponse).ok()).toBeTruthy();

        await clickTab(page, "SOAP");
        const soapResponse = page.waitForResponse(response => response.request().method() === "POST" && /\/WsWorkunits\/WUQuery\?/.test(response.url()));
        await page.getByRole("button", { name: "Submit", exact: true }).click();
        const response = await soapResponse;
        expect(response.ok()).toBeTruthy();
        expect(response.request().headers()["content-type"]).toContain("text/xml");
        expect(response.request().postData()).toContain("<Owner>nobody_rjsf</Owner>");
        await expect(page.getByRole("region", { name: "Response", exact: true })).toContainText("WUQueryResponse");
    });

    test("Whitespace-only SOAP values are preserved in a real request", async ({ page }) => {
        await page.goto("/WsWorkunits/WUQuery?ver_=2.12&form&.PageSize=1");
        await page.locator("#root_Owner").fill("   ");
        await clickTab(page, "SOAP");
        await expect.poll(() => editorValue(page, "SOAP")).toContain("<Owner>   </Owner>");
        const submitted = page.waitForRequest(request => request.method() === "POST" && /\/WsWorkunits\/WUQuery\?/.test(request.url()));
        await page.getByRole("button", { name: "Submit", exact: true }).click();
        expect((await submitted).postData()).toContain("<Owner>   </Owner>");
    });

    test("REST shows the real versioned WUQuery endpoint", async ({ page }) => {
        await page.goto("/WsWorkunits/WUQuery?ver_=2.12&restrequest");
        await expect.poll(() => editorValue(page, "REST")).toMatch(/^https?:\/\//);
        const url = new URL(await editorValue(page, "REST"));
        expect(url.pathname).toBe("/WsWorkunits/WUQuery.json");
        expect(url.searchParams.get("ver_")).toBe("2.12");
    });

    test("Real information tabs return XML and JSON service data", async ({ request }) => {
        for (const flag of ["wsdl", "xsd", "reqxml_", "respxml_", "reqjson_", "respjson_"]) {
            const response = await request.get(`/WsWorkunits/WUDetails?ver_=2.12&${flag}`);
            expect(response.ok()).toBeTruthy();
            const text = await response.text();
            expect(text).not.toContain('id="index-esp"');
            if (flag.includes("json")) {
                expect(JSON.parse(text)).toBeTruthy();
            } else {
                expect(response.headers()["content-type"]).toMatch(/xml/);
            }
        }
    });

    for (const [label, flag] of [
        ["Form", "form"], ["SOAP", "soap"], ["JSON", "json"], ["WSDL", "wsdl"],
        ["XSD", "xsd"], ["XMLRequest", "reqxml_"], ["XMLResponse", "respxml_"],
        ["JSONRequest", "reqjson_"], ["JSONResponse", "respjson_"]
    ]) {
        test(`${label} tab flag survives direct navigation and endpoint changes`, async ({ page }) => {
            await page.setViewportSize({ width: 1800, height: 1000 });
            const main = page.getByRole("main");
            await page.goto(`/WsWorkunits/WUDetails?ver_=2.12&${flag}`);
            await expect(main.getByRole("tab", { name: label, exact: true })).toHaveAttribute("aria-selected", "true");
            const panel = main.getByRole("tabpanel", { name: label, exact: true });
            await expect(panel).toBeVisible();
            if (flag !== "form") {
                await expect.poll(() => panel.locator(".CodeMirror").evaluate(element =>
                    (element as HTMLElement & { CodeMirror: { getValue(): string } }).CodeMirror.getValue().length
                )).toBeGreaterThan(0);
            }
            await page.getByRole("navigation").getByRole("link", { name: "WUQuery", exact: true }).click();
            await expect.poll(() => new URL(page.url()).pathname + new URL(page.url()).search)
                .toBe(`/WsWorkunits/WUQuery?ver_=2.12&${flag}`);
            await expect(main.getByRole("tab", { name: label, exact: true })).toHaveAttribute("aria-selected", "true");
        });
    }

    test("Tab flags survive browser history", async ({ page }) => {
        await page.setViewportSize({ width: 1800, height: 1000 });
        const main = page.getByRole("main");
        await page.goto("/WsWorkunits/WUQuery?ver_=2.12&form&.Owner=initial_owner");
        await page.locator("#root_Owner").fill("edited_owner");
        for (const [label, flag] of [["JSON", "json"], ["SOAP", "soap"], ["WSDL", "wsdl"]]) {
            await clickTab(page, label);
            await expect.poll(() => new URL(page.url()).searchParams.has(flag)).toBe(true);
        }
        await page.goBack();
        await expect(main.getByRole("tab", { name: "SOAP", exact: true })).toHaveAttribute("aria-selected", "true");
        await page.goBack();
        await expect(main.getByRole("tab", { name: "JSON", exact: true })).toHaveAttribute("aria-selected", "true");
        await page.goBack();
        await expect(main.getByRole("tab", { name: "Form", exact: true })).toHaveAttribute("aria-selected", "true");
        await expect(page.locator("#root_Owner")).toHaveValue("edited_owner");
    });

    test("Live service list and sidebar expose real form methods", async ({ request, page }) => {
        const response = await request.get("/WsSMC/?rjsf_");
        expect(response.ok()).toBeTruthy();
        const serviceList = await response.json();
        expect(serviceList.service).toBe("WsSMC");
        expect(serviceList.methods).toContain("Activity");
        expect(serviceList.requestPort).toBeGreaterThan(0);
        expect(serviceList.services.find((service: { name: string }) => service.name === "WsSMC").port).toBe(serviceList.requestPort);
        expect(serviceList.services.map((service: { name: string }) => service.name)).toContain("WsWorkunits");

        await page.goto("/WsWorkunits/WUQuery?ver_=2.12&form");
        const navigation = page.getByRole("navigation");
        await expect(navigation.getByRole("link", { name: "WUQuery", exact: true })).toBeVisible();
        await expect(navigation.getByRole("link", { name: "WUDetails", exact: true })).toBeVisible();
        await navigation.getByRole("link", { name: "WUDetails", exact: true }).click();
        await expect(page).toHaveURL(/\/WsWorkunits\/WUDetails\?ver_=2\.12&form$/);
        await expect(page.locator("#root_WUID")).toBeVisible();
    });

    test("Live service dropdown switches to another form service", async ({ page }) => {
        await page.goto("/WsWorkunits/WUDetails?ver_=2.12&form");
        const services = page.getByRole("navigation").getByRole("combobox", { name: "Services" });
        await expect(services).toHaveText("WsWorkunits");
        await services.click();
        await page.getByRole("option", { name: "WsSMC", exact: true }).click();
        await expect(page).toHaveURL(/\/WsSMC\/Activity\?ver_=[\d.]+&form$/);
        await expect(services).toHaveText("WsSMC");
        await expect(page.getByRole("button", { name: "Submit", exact: true })).toBeVisible();
    });

    test("Single-panel dock tabs stay hidden without leaving gaps when switching services", async ({ page }) => {
        await page.goto("/WsWorkunits/WUDetails?ver_=2.12&form");
        const services = page.getByRole("navigation").getByRole("combobox", { name: "Services" });
        const dockTabs = page.locator(".lm-DockPanel-tabBar");
        await expect(dockTabs).toHaveCount(3);
        const visibleDockTabs = page.locator(".lm-DockPanel-tabBar .lm-TabBar-tab:visible");
        await expect(visibleDockTabs).toHaveCount(0);

        await page.evaluate(() => {
            const root = document.documentElement;
            let framePending = false;
            new MutationObserver(() => {
                if (!framePending) {
                    framePending = true;
                    requestAnimationFrame(() => {
                        framePending = false;
                        const tabs = Array.from(document.querySelectorAll<HTMLElement>(".lm-DockPanel-tabBar .lm-TabBar-tab"));
                        if (tabs.some(tab => {
                            const style = getComputedStyle(tab);
                            const bounds = tab.getBoundingClientRect();
                            return style.display !== "none" && style.visibility !== "hidden" && bounds.width > 0 && bounds.height > 0;
                        })) {
                            root.dataset.visibleDockTabs = "true";
                        }
                        const panels = Array.from(document.querySelectorAll<HTMLElement>(".lm-DockPanel-widget")).map(panel => panel.getBoundingClientRect());
                        const bars = Array.from(document.querySelectorAll<HTMLElement>(".lm-DockPanel-tabBar"));
                        if (bars.some(bar => {
                            const bounds = bar.getBoundingClientRect();
                            const panel = panels.filter(panel => Math.abs(panel.x - bounds.x) < 1 && panel.y >= bounds.y)
                                .sort((a, b) => a.y - b.y)[0];
                            return panel && panel.top - bounds.bottom > 1;
                        })) {
                            root.dataset.dockTabGap = "true";
                        }
                    });
                }
            }).observe(document.body, { attributes: true, attributeFilter: ["class", "style"], childList: true, subtree: true });
        });

        for (const service of ["WsSMC", "WsWorkunits", "WsSMC"]) {
            await services.click();
            await page.getByRole("option", { name: service, exact: true }).click();
            await expect(services).toHaveText(service);
            await page.waitForTimeout(100);
        }

        await expect(page.locator("html")).not.toHaveAttribute("data-visible-dock-tabs", "true");
        await expect(page.locator("html")).not.toHaveAttribute("data-dock-tab-gap", "true");
        await expect(visibleDockTabs).toHaveCount(0);
    });

    test("Numeric enum selections serialize using the live WUCopyQuerySet schema", async ({ page }) => {
        await page.goto("/WsWorkunits/WUCopyQuerySet?ver_=2.12&form");
        await page.getByRole("checkbox", { name: "Include all optional parameters", exact: true }).uncheck();
        await page.getByRole("checkbox", { name: "Include parameter: Activate", exact: true }).check();
        const activate = page.getByRole("combobox", { name: "Activate", exact: true });
        await activate.click();
        await page.getByRole("option", { name: "1 - Activate query", exact: true }).click();
        await clickTab(page, "JSON");
        expect(JSON.parse(await editorValue(page, "JSON")).WUCopyQuerySet.Activate).toBe(1);
    });

    test("Optional inclusion controls affect a real WUQuery submission", async ({ page }) => {
        await page.goto("/WsWorkunits/WUQuery?ver_=2.12&form&.Owner=nobody_rjsf&.PageSize=1");
        const includeOwner = page.getByRole("checkbox", { name: "Include parameter: Owner", exact: true });
        await includeOwner.uncheck();
        await clickTab(page, "JSON");
        expect(JSON.parse(await editorValue(page, "JSON")).WUQuery).not.toHaveProperty("Owner");

        await clickTab(page, "Form");
        await includeOwner.check();
        const submitted = page.waitForResponse(response => response.request().method() === "POST" && response.url().includes("/WsWorkunits/WUQuery.json"));
        await page.getByRole("button", { name: "Submit", exact: true }).click();
        const response = await submitted;
        expect(response.ok()).toBeTruthy();
        expect(response.request().postDataJSON().WUQuery.Owner).toBe("nobody_rjsf");
    });

    test("SOAP exceptions are reported from a real invalid workunit response", async ({ page }) => {
        await page.goto("/WsWorkunits/WUInfo?ver_=2.12&form&.Wuid=W00000000-000000");
        await clickTab(page, "SOAP");
        await page.getByRole("button", { name: "Submit", exact: true }).click();
        const response = page.getByRole("region", { name: "Response", exact: true });
        await expect(response.getByRole("group").getByText(/^Exception/)).toBeVisible();
        await expect(response).toContainText("<Exceptions>");
    });
});
