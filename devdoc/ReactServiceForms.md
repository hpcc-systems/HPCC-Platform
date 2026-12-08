# React (rjsf) ESP Service Forms

ESP has always generated XSLT test forms for its services (previously `/<Service>/<Method>?form`, now `/<Service>/<Method>?form&legacy`) and for published
queries (`/WsEcl/forms/ecl/query/<querySet>/<query>`). This document covers the new
[react-jsonschema-form](https://rjsf-team.github.io/react-jsonschema-form/docs/) (rjsf) definitions generated
from service method XSDs. Service forms render as standalone React pages with service navigation, without the
ECL Watch frame. Published-query test pages continue using their existing forms. Service `?form` URLs directly
open the React page with the Form tab
selected, preserving version and request parameters. Add `&legacy` to continue using the XSLT page.

## Endpoints

| Request | Description |
|---|---|
| `GET /<Service>/[?ver_=<version>]` | Generic service index opens the standalone React page's first form; service overrides retain their behavior. |
| `GET /<Service>/?legacy[&ver_=<version>]` | Generic legacy service index with links to the XSLT forms; service overrides retain their behavior. |
| `GET /<Service>/<Method>?form[&ver_=<version>]` | Generic standalone React Form tab, preserving parameters; custom form handlers retain their behavior. |
| `GET /<Service>/<Method>?form&legacy[&ver_=<version>]` | Legacy XSLT service form. |
| `GET /<Service>/<Method>?soap` / `?json` | React request editor selected by the URL flag. |
| Browser `GET /<Service>/<Method>?wsdl`, `?xsd`, `?reqxml_`, `?respxml_`, `?reqjson_`, `?restrequest`, `?respjson_` | React information tab selected by the URL flag. |
| `GET /<Service>/?form` | Standalone React form page; opens the service's first form. |
| `GET /<Service>/<Method>?rjsf_[&ver_=<version>]` | Envelope for an ECM or dynamic ESDL method. |
| `GET /<Service>/?rjsf_[&ver_=<version>]` | The service's React form methods, and the ESP services that have them. |
Access control is the same as for `?form`. On error the response is `{"error": "<message>"}` with HTTP status
500. Library queries and methods with no request element at the requested version return an error.
The generic index and form handlers validate the service and method before serving the React page;
unknown services or methods return HTTP 404 immediately.

Service index and form requests continue through the binding's virtual `onGetIndex` and `onGetXForm`
handlers. React rendering is the default only in the base implementations, when assets are available
and `legacy` is absent. `/WsSMC` therefore continues invoking `Activity` unless `api_only=true`, which
delegates to the generic service index. Dynamic ESDL bindings retain their custom XSLT forms, including
the configured Roxie Test button; that functionality is not replaced by the React service forms or
the separate published-query WsECL forms.

The service form list has this format:

```json
{
  "service": "WsWorkunits", "version": "2.12", "methods": ["GVCAjaxGraph", "Ping", "..."],
  "services": [ { "name": "wssql", "port": 8510, "protocol": "http" }, { "name": "WsWorkunits", "port": 8010, "protocol": "http" } ]
}
```

- `methods` matches the generic service index (excluding `noform` methods), even when a service overrides its
  index page (for example WsSMC).
- Without `ver_`, the form list and method envelope use the binding's configured `defaultServiceVersion`.
  The list falls back to the WSDL version when no default is configured. Explicit versions take precedence.
- `services` covers every port of the ESP process that uses the request's protocol. A separate listener (http
  vs https) has its own list. Methods are filtered with the same version and feature-access checks as the service index.
  Names are the URL names, sorted case-insensitively.
- Each binding discovers its service name, version and eligible methods using a separate context, leaving
  the request's service and version unchanged. Discovery retains the request's security manager, user and
  authorization maps; it does not authenticate that user against each candidate binding's auth server.
  This preserves the historical context used for ECM `access` checks, not a cross-binding authentication guarantee.

## Envelope

```json
{
  "service": "WsWorkunits", "method": "WUQuery", "version": "2.12",
  "requestRoot": "WUQuery", "soapRoot": "WUQueryRequest", "requestLabel": "WUQueryRequest", "description": "...", "help": "...",
  "submit": { "url": "/WsWorkunits/WUQuery.json?ver_=2.12", "method": "POST" },
  "schema": { "$schema": "http://json-schema.org/draft-07/schema#", "type": "object", "properties": {}, "definitions": {} },
  "uiSchema": { "ui:order": [] },
  "unsupported": [ { "path": "/Foo", "hint": "form_ui" } ]
}
```

- `schema` is draft-07 JSON Schema. Named XSD types become `definitions` / `$ref`.
- Repeated elements retain their XSD occurrence bounds as `minItems` and finite `maxItems`.
- `uiSchema` holds the rjsf presentation hints. Field order, textareas (`formRows`), password widgets,
  collapsed sections, and the `select` / `option` annotations are mapped.
- Enum values and labeled `oneOf` constants retain their schema type: numeric options are JSON numbers,
  boolean options are JSON booleans, and string options remain strings. Selected defaults use the same type.
  Numeric XML literals are normalized to valid JSON numbers. Nested choice, sequence, and all groups
  retain their alternative branches and required fields.
- `unsupported` lists form annotations that have no rjsf equivalent (for example `form_ui` and `html_head`).
- To submit, POST `{ "<requestRoot>": <formData> }` as JSON to `submit.url`.
- Binary (`format: "data-url"`) fields retain file metadata in the widget, but JSON and SOAP request
  serialization sends only the raw base64 content, including in nested objects and arrays.
- JSON submissions wrap form data under `requestRoot`; SOAP submissions use the separate `soapRoot` body element
  (or `requestRoot` when `soapRoot` is omitted). They use `submit.url` without
  `.json`. ESP picks the response format from the request body (a JSON body
  always gets a JSON response, even for `.xml` URLs or `Accept: text/xml`), so an XML response requires
  a SOAP request.

The C++ converter is in `esp/bindings/http/platform/rjsfschema.{hpp,cpp}`. Its unit tests run with:

```bash
unittests RjsfSchemaTest -v
```

## Rendering

- `/<Service>/<Method>?ver_=<version>&form` renders a standalone form for any ESP method, with no ECL Watch
  frame for bindings using the generic form handler. The generic service index (`/<Service>/`) opens this
  view by default; `?legacy` opens the old generic service index with its original XSLT form links,
  without per-method React links. Custom index and form handlers remain in control of their requests.
- A scrollable left sidebar lists the service's React forms (from `/<Service>/?rjsf_` at the current `ver_`),
  in index order, and highlights the selected method. Its title is a service dropdown listing the ESP services
  from the same list; services on another port show `(:<port>)`. Selecting a service on the same origin switches
  in place to that service's first form at its default version. A service on another port loads the
  page from that port. If the list is unavailable, the title shows the service name. Below the title, a
  **Legacy** link opens the old service index (`/<Service>/?ver_=<ver>&legacy`) at the selected version.
  Below it, a **WSDL** link, separated from the form list by a line, opens the service's WSDL (`/<Service>/?ver_=<ver>&wsdl`) in a new tab. By default the
  sidebar is just wide enough for the widest service dropdown option (including its icon and padding) or form name,
  up to half the page; it is refitted when the
  service changes. Selecting a link switches forms without reloading the page and updates
  the URL; browser Back/Forward and opening links in another tab work normally. Each selection starts a fresh
  form; initial dotted URL parameters are not carried to other methods. The selected form fills the remaining
  host width. A form list load failure shows an error and retry action
  without preventing use of the selected form.
- The standalone page uses ECL Watch's Dock Panel: service forms on the left, the request form at top right,
  and an always-visible Response pane at bottom right. Drag the splitters to resize the panes; each pane
  scrolls independently. The Response pane starts with an empty read-only JSON editor and displays submission
  progress, transport errors, service exceptions, datasets, and JSON output. The pane has no title.
  Reset or switching methods clears the response without removing the pane.
- Switching methods keeps the request tabs and request/response editor hosts mounted. Only the endpoint's
  request fields, values, inclusion state, and response data are reset; the selected tab is preserved and
  displays the new method's content. Loading state and retry errors
  stay inside the request pane. The raw request editor also remains mounted when returning to the Form tab.
  Switching methods cancels pending schema loads and ignores late submission results from the previous method.
- The selected tab is stored as a bare URL flag: `form`, `soap`, `json`, `wsdl`, `xsd`, `reqxml_`,
  `respxml_`, `reqjson_`, `restrequest`, or `respjson_`. Selecting a tab updates browser history without reloading or
  resetting request edits. Reloads, direct links, endpoint switches, and Back/Forward restore that tab.
  An invalid raw request blocks switching back to another request tab and keeps its current URL flag.
- The standalone request pane has **Form**, **SOAP**, and **JSON** tabs. Switching tabs imports the current
  request and populates the destination view, including nested fields, arrays, numeric and boolean values,
  and optional-parameter inclusion. SOAP displays a complete SOAP 1.1 envelope; JSON displays the
  request-root object. Unchanged editor views preserve the form's excluded values and nested inclusion
  checkboxes; edited payloads update inclusion according to which parameters are present.
  Included numeric and boolean fields without defaults serialize as `0` and `false` until a value is entered;
  clearing their inclusion checkbox omits them instead.
  Invalid editor input shows an error and blocks switching without discarding edits.
  The endpoint heading, inclusion checkbox, Submit, and Reset appear above the tabs. Submit is a regular
  button: the raw tabs submit their displayed payload and use their own response format; Form retains
  schema validation and submits JSON. The inclusion checkbox works in all three request tabs, updating
  the displayed payload while retaining excluded form values. Invalid editor input blocks inclusion
  changes and displays an error. Reset restores the initial
  request across all views.
- The editable **SOAP** request uses explicit opening and closing tags for empty elements (for example
  `<Start></Start>`) to make entering values easier. Read-only XML views retain compact empty elements.
  Whitespace-only string values are preserved when formatting and submitting SOAP.
- Six additional read-only tabs mirror the legacy service form's information links: **WSDL**, **XSD**,
  **XMLRequest**, **XMLResponse**, **JSONRequest**, and **JSONResponse**. They load the service's
  `?wsdl`, `?xsd`, `?reqxml_`, `?respxml_`, `?reqjson_`, and `?respjson_` endpoints at the selected version.
  Viewing these tabs does not change request values, inclusion checkboxes, or unfinished editor input.
  The shared Submit, Reset, and inclusion checkbox remain visible but disabled on information tabs.
  Failed loads show an error and Retry action; tabs that do not fit are available from the overflow menu.
  Switching methods keeps the selected information editor mounted, clearing its old content while loading.
  Retry errors do not replace the editor. Only loading the service's endpoint list shows a loading spinner;
  internal request and information panes load without spinners. Submission progress is still shown in the Response pane.
  Browser navigation (`Accept: text/html`) to a method's information URL opens the React tab. Non-HTML
  clients continue receiving the original raw XML/JSON. Add `&legacy` to force raw information in a browser;
  the information editors use this flag for their fetches. Service-level WSDL URLs remain raw.
  XML information is pretty printed with indentation, including the XML request and response examples.
- **RESTRequest** converts the `?reqjson_` sample into a versioned GET URL using `submit.url`.
  The editor contains only the URL, without a `GET` prefix.
  The sample can be wrapped in either `requestRoot` or the envelope's `requestLabel` (for example,
  `ExecuteSQLRequest` for `ExecuteSQL`). Submission editors continue using `requestRoot`.
  Parameters are URL-encoded using ESP's dotted paths for nested fields and indexed array items.
  Arrays include an `itemcount`; primitive array wrappers omit the XML item name (for example
  `Names.itemcount=2&Names.0=one&Names.1=two`), while struct and enum arrays retain it (for example
  `ApplicationValues.ApplicationValue.itemcount=1&ApplicationValues.ApplicationValue.0.Name=example`).
  An unexpected root or non-object request shows an error with a Retry action.
- The standalone page loads its schema from `?rjsf_` on the same service origin and preserves `ver_`.
  `index-esp.html` is a separate Vite entry deployed with the other ESP files; the browser stays at the service URL.
- CMake stages `index-esp.html` alongside the other HTML entries and tracks its generated output. Deploy the
  ECL Watch assets as well as the ESP library; a library-only update leaves the standalone page unavailable.
  The shared form component is copied with `configure_file(COPYONLY)` so its edits refresh CMake's staged
  source before rebuilding the frontend. Verify deployed forms on the ESP port, not only on the Vite development server.
- Forms use compact controls and 4px object-field spacing. Request forms and their editors fill the available
  host width, retaining the label column and adapting when the host resizes.
- Boolean value checkboxes align with the input column; their labels remain in the label column.
- File upload controls and selected-file details align with the input column; their labels remain in the label column.
- Submit and Reset appear on the form title row. Submit remains associated with the request form for validation
  and keyboard submission; Reset restores the original values and inclusion state.
- Form submission and Enter submit JSON; use the SOAP tab to submit XML.
  SOAP responses appear formatted in a read-only XML editor, with `Exception` and SOAP `Fault` elements
  shown as errors.
- Single-array wrapper objects render one combined heading (for example **Scopes / Scope**) and one inclusion
  checkbox. The JSON wrapper is preserved on submission. Array add/remove/reorder controls are compact
  24px buttons, with row controls aligned beside the editors.
- Optional request fields have an **Include parameter** checkbox, initially checked as in the legacy forms.
  Unchecking disables the editor and omits that property from the JSON request without discarding its value.
  This also works for nested objects and arrays. Required fields cannot be unchecked.
- The checkbox beside the form title toggles all optional request fields, including nested fields.
  It shows a mixed state when only some fields are included; required fields are unaffected.
- Checked text fields can send an explicit empty string; unchecked fields are absent. False and zero remain
  real values, not omission markers. Numeric and enum inputs must contain a valid value or be omitted.
  Checked empty objects and their checked children are included in JSON and SOAP request editors, including
  empty formatted strings. Empty arrays are included as `[]` in JSON and as zero repeated elements in SOAP.
  Switching between unchanged request editors preserves the form's inclusion state and empty arrays.
  Only included data is validated; excluded objects do not trigger errors for their required children.
  Reset restores the original values and re-enables all fields.
- URL parameters of the form `.Field.Sub=value` prefill the form. When any are present, schema defaults are
  not applied (the same as the legacy forms).
  Prototype-related path segments are rejected with a logged warning and form load error. Recursive object schemas only
  initialize the first absent occurrence of a type on each branch; supplied nested values are preserved.
- The implementation is in `esp/src/src-react/comms/rjsf.ts` and
  `esp/src/src-react/components/forms/RjsfServiceForm.tsx`. The Playwright test is
  `esp/src/tests/v9-rjsf-forms.spec.ts`.
