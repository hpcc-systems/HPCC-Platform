/*##############################################################################

    HPCC SYSTEMS software Copyright (C) 2026 HPCC Systems®.

    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
############################################################################## */

#pragma once

#include "jlib.hpp"
#include "jstring.hpp"
#include "esphttp.hpp"

// Generates react-jsonschema-form (https://rjsf-team.github.io/react-jsonschema-form/docs/) definitions
// from the XSDs ESP already produces for its test forms (ESP/ESDL service methods).

// Envelope metadata returned alongside the schema.  Empty fields are omitted from the output.
struct esp_http_decl RjsfFormInfo
{
    StringAttr service;
    StringAttr method;
    StringAttr version;
    StringAttr requestElement;  // name of the global xsd:element describing the request
    StringAttr requestRoot;     // name of the JSON root object to wrap formData in when submitting
    StringAttr soapRoot;        // name of the SOAP request element
    StringAttr operationNamespace;
    StringAttr requestLabel;
    StringAttr description;
    StringAttr help;
    StringAttr submitUrl;
    StringAttr submitMethod;
};

// Converts the global element named requestElement within xsd into a draft-07 JSON Schema, an rjsf uiSchema
// and a JSON array describing form hints that could not be mapped.  alternateElement is tried when neither
// requestElement nor "<requestElement>Request" is found.  Throws an IException on invalid input.
extern esp_http_decl void xsdToRjsf(const char *xsd, const char *requestElement, StringBuffer &schemaJson, StringBuffer &uiSchemaJson, StringBuffer &unsupportedJson, const char *alternateElement = nullptr);

// Builds the complete envelope served by ?rjsf_ requests.
extern esp_http_decl StringBuffer &buildRjsfEnvelope(StringBuffer &out, const char *xsd, const RjsfFormInfo &info);
