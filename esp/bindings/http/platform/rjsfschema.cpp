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

#include "rjsfschema.hpp"

#include "jexcept.hpp"
#include "jlog.hpp"
#include "jptree.hpp"

#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace
{

// Minimal ordered JSON document model - property order matters for rjsf rendering.
class RjsfJson : public CInterface
{
public:
    enum Kind { jObject, jArray, jString, jRaw };

    explicit RjsfJson(Kind _kind) : kind(_kind)
    {
    }

    RjsfJson(Kind _kind, const char *_value) : kind(_kind), value(_value)
    {
    }

    static RjsfJson *createObject()
    {
        return new RjsfJson(jObject);
    }

    static RjsfJson *createArray()
    {
        return new RjsfJson(jArray);
    }

    bool isEmpty() const
    {
        return members.empty() && items.empty();
    }

    RjsfJson *queryMember(const char *name) const
    {
        for (const auto &member : members)
        {
            if (member.first == name)
                return member.second.get();
        }
        return nullptr;
    }

    // Takes ownership of child; replaces any existing member with the same name.
    RjsfJson *set(const char *name, RjsfJson *child)
    {
        for (auto &member : members)
        {
            if (member.first == name)
            {
                member.second.setown(child);
                return child;
            }
        }
        members.emplace_back(name, Owned<RjsfJson>(child));
        return child;
    }

    void setString(const char *name, const char *text)
    {
        set(name, new RjsfJson(jString, text));
    }

    void setRaw(const char *name, const char *raw)
    {
        set(name, new RjsfJson(jRaw, raw));
    }

    void setBool(const char *name, bool flag)
    {
        setRaw(name, flag ? "true" : "false");
    }

    void setLinked(const char *name, RjsfJson *child)
    {
        set(name, LINK(child));
    }

    RjsfJson *ensureObject(const char *name)
    {
        RjsfJson *existing = queryMember(name);
        if (existing)
            return existing;
        return set(name, createObject());
    }

    void remove(const char *name)
    {
        for (auto it = members.begin(); it != members.end(); ++it)
        {
            if (it->first == name)
            {
                members.erase(it);
                return;
            }
        }
    }

    RjsfJson *append(RjsfJson *child)
    {
        items.emplace_back(child);
        return child;
    }

    void appendString(const char *text)
    {
        append(new RjsfJson(jString, text));
    }

    size_t size() const
    {
        return kind == jArray ? items.size() : members.size();
    }

    // Links (does not deep copy) every member into target, replacing same-named members.
    void copyMembersTo(RjsfJson *target) const
    {
        for (const auto &member : members)
            target->setLinked(member.first.c_str(), member.second.get());
    }

    bool isString(const char *text) const
    {
        return kind == jString && value == text;
    }

    void serialize(StringBuffer &out) const
    {
        delimitJSON(out);
        switch (kind)
        {
        case jObject:
        {
            out.append('{');
            for (const auto &member : members)
            {
                appendJSONName(out, member.first.c_str());
                member.second->serialize(out);
            }
            out.append('}');
            break;
        }
        case jArray:
        {
            out.append('[');
            for (const auto &item : items)
                item->serialize(out);
            out.append(']');
            break;
        }
        case jString:
            appendJSONValue(out, nullptr, value.c_str());
            break;
        case jRaw:
            out.append(value.c_str());
            break;
        }
    }

private:
    Kind kind;
    std::string value;
    std::vector<std::pair<std::string, Owned<RjsfJson>>> members;
    std::vector<Owned<RjsfJson>> items;
};

const char *localName(const char *qname)
{
    if (!qname)
        return nullptr;
    const char *colon = strrchr(qname, ':');
    return colon ? colon + 1 : qname;
}

bool isUnbounded(const char *maxOccurs)
{
    if (isEmptyString(maxOccurs))
        return false;
    if (strieq(maxOccurs, "unbounded"))
        return true;
    return atoi(maxOccurs) > 1;
}

bool toJsonOccurrence(const char *value, std::string &number)
{
    if (isEmptyString(value))
        return false;
    for (const char *p = value; *p; ++p)
    {
        if (*p < '0' || *p > '9')
            return false;
    }
    const char *significant = value;
    while (significant[0] == '0' && significant[1])
        ++significant;
    number.assign(significant);
    return true;
}

bool isNumeric(const char *text)
{
    if (isEmptyString(text))
        return false;
    char *end = nullptr;
    strtod(text, &end);
    return end && *end == '\0';
}

bool toJsonNumber(const char *text, std::string &number)
{
    if (isEmptyString(text))
        return false;

    const char *cursor = text;
    bool negative = false;
    if (*cursor == '+' || *cursor == '-')
    {
        negative = *cursor == '-';
        cursor++;
    }

    const char *integerStart = cursor;
    while (*cursor >= '0' && *cursor <= '9')
        cursor++;
    const char *integerEnd = cursor;

    const char *fractionStart = nullptr;
    const char *fractionEnd = nullptr;
    if (*cursor == '.')
    {
        fractionStart = ++cursor;
        while (*cursor >= '0' && *cursor <= '9')
            cursor++;
        fractionEnd = cursor;
    }
    if (integerStart == integerEnd && (!fractionStart || fractionStart == fractionEnd))
        return false;

    const char *exponentStart = nullptr;
    if (*cursor == 'e' || *cursor == 'E')
    {
        exponentStart = cursor++;
        if (*cursor == '+' || *cursor == '-')
            cursor++;
        const char *exponentDigits = cursor;
        while (*cursor >= '0' && *cursor <= '9')
            cursor++;
        if (exponentDigits == cursor)
            return false;
    }
    if (*cursor)
        return false;

    number.clear();
    if (negative)
        number.push_back('-');
    const char *significantInteger = integerStart;
    while (significantInteger + 1 < integerEnd && *significantInteger == '0')
        significantInteger++;
    if (significantInteger == integerEnd)
        number.push_back('0');
    else
        number.append(significantInteger, integerEnd);
    if (fractionStart && fractionStart != fractionEnd)
    {
        number.push_back('.');
        number.append(fractionStart, fractionEnd);
    }
    if (exponentStart)
        number.append(exponentStart, cursor);
    return true;
}

class CXsdToRjsf
{
public:
    CXsdToRjsf(const char *xsd)
    {
        if (isEmptyString(xsd))
            throw makeStringException(-1, "rjsf: empty schema");
        Owned<IPropertyTree> doc = createPTreeFromXMLString(xsd, ipt_ordered, (PTreeReaderOptions)(ptr_ignoreWhiteSpace | ptr_ignoreNameSpaces));
        if (streq(doc->queryName(), "schema"))
            schemaRoot.setown(doc.getClear());
        else
        {
            IPropertyTree *found = doc->queryPropTree(".//schema");
            if (!found)
                throw makeStringException(-1, "rjsf: xsd:schema element not found");
            schemaRoot.set(found);
        }

        //Collect the prefixes bound to the XML Schema namespace so builtin types can be distinguished from
        //same-named user types.
        Owned<IAttributeIterator> attrs = schemaRoot->getAttributes();
        ForEach(*attrs)
        {
            const char *attrName = attrs->queryName();
            if (strncmp(attrName, "@xmlns:", 7) == 0 && streq(attrs->queryValue(), "http://www.w3.org/2001/XMLSchema"))
                xsdPrefixes.insert(attrName + 7);
        }
        if (xsdPrefixes.empty())
        {
            xsdPrefixes.insert("xsd");
            xsdPrefixes.insert("xs");
        }
        definitions.setown(RjsfJson::createObject());
        unsupported.setown(RjsfJson::createArray());
    }

    void convert(const char *requestElement, const char *alternateElement, StringBuffer &schemaJson, StringBuffer &uiSchemaJson, StringBuffer &unsupportedJson)
    {
        IPropertyTree *element = findGlobal("element", requestElement);
        if (!element && !isEmptyString(requestElement))
        {
            VStringBuffer alternative("%sRequest", requestElement);
            element = findGlobal("element", alternative);
        }
        // ESP names the request element after the request structure unless it is "<Method>Request"
        if (!element && !isEmptyString(alternateElement))
            element = findGlobal("element", alternateElement);
        if (!element)
            throwStringExceptionV(-1, "rjsf: request element '%s' not found in schema", requestElement);

        Owned<RjsfJson> schema = RjsfJson::createObject();
        schema->setString("$schema", "http://json-schema.org/draft-07/schema#");
        Owned<RjsfJson> ui = RjsfJson::createObject();

        IPropertyTree *complexType = element->queryPropTree("complexType");
        const char *type = element->queryProp("@type");
        if (!complexType && type && !isBuiltin(type))
            complexType = findGlobal("complexType", localName(type));
        if (complexType)
            buildObject(*complexType, schema, ui, "");
        else
            schema->setString("type", "object");

        if (!definitions->isEmpty())
            schema->setLinked("definitions", definitions);

        schema->serialize(schemaJson);
        ui->serialize(uiSchemaJson);
        unsupported->serialize(unsupportedJson);
    }

private:
    IPropertyTree *findGlobal(const char *kind, const char *name)
    {
        if (isEmptyString(name))
            return nullptr;
        VStringBuffer xpath("%s[@name='%s']", kind, name);
        return schemaRoot->queryPropTree(xpath);
    }

    bool isBuiltin(const char *qname) const
    {
        const char *colon = strchr(qname, ':');
        if (!colon)
            return false;
        std::string prefix(qname, colon - qname);
        return xsdPrefixes.count(prefix) != 0;
    }

    void addUnsupported(const char *path, const char *hint)
    {
        RjsfJson *entry = unsupported->append(RjsfJson::createObject());
        entry->setString("path", isEmptyString(path) ? "/" : path);
        entry->setString("hint", hint);
    }

    static void mapBuiltin(const char *local, RjsfJson *schema, RjsfJson *ui)
    {
        if (streq(local, "boolean"))
            schema->setString("type", "boolean");
        else if (streq(local, "long") || streq(local, "unsignedLong"))
        {
            schema->setString("type", "string");
            schema->setString("pattern", streq(local, "long") ? "^[+-]?[0-9]+$" : "^\\+?[0-9]+$");
            schema->setBool("x-hpcc-numeric-string", true);
            schema->setString("default", "0");
        }
        else if (streq(local, "int") || streq(local, "integer") || streq(local, "short") || streq(local, "byte"))
            schema->setString("type", "integer");
        else if (streq(local, "unsignedInt") || streq(local, "unsignedShort") || streq(local, "unsignedByte") || streq(local, "nonNegativeInteger"))
        {
            schema->setString("type", "integer");
            schema->setRaw("minimum", "0");
        }
        else if (streq(local, "positiveInteger"))
        {
            schema->setString("type", "integer");
            schema->setRaw("minimum", "1");
        }
        else if (streq(local, "nonPositiveInteger"))
        {
            schema->setString("type", "integer");
            schema->setRaw("maximum", "0");
        }
        else if (streq(local, "negativeInteger"))
        {
            schema->setString("type", "integer");
            schema->setRaw("maximum", "-1");
        }
        else if (streq(local, "double") || streq(local, "float") || streq(local, "decimal"))
            schema->setString("type", "number");
        else if (streq(local, "date"))
        {
            schema->setString("type", "string");
            schema->setString("format", "date");
        }
        else if (streq(local, "dateTime"))
        {
            schema->setString("type", "string");
            schema->setString("format", "date-time");
        }
        else if (streq(local, "time"))
        {
            schema->setString("type", "string");
            schema->setString("format", "time");
        }
        else if (streq(local, "base64Binary"))
        {
            schema->setString("type", "string");
            schema->setString("format", "data-url");
        }
        else
            schema->setString("type", "string");
    }

    static RjsfJson *enumValue(RjsfJson *schema, const char *value)
    {
        RjsfJson *type = schema->queryMember("type");
        if (type && (type->isString("integer") || type->isString("number")))
        {
            std::string number;
            if (!toJsonNumber(value, number))
                throwStringExceptionV(-1, "Invalid numeric enum value '%s'", value);
            return new RjsfJson(RjsfJson::jRaw, number.c_str());
        }
        if (type && type->isString("boolean"))
        {
            if (strieq(value, "true") || streq(value, "1"))
                return new RjsfJson(RjsfJson::jRaw, "true");
            if (strieq(value, "false") || streq(value, "0"))
                return new RjsfJson(RjsfJson::jRaw, "false");
            throwStringExceptionV(-1, "Invalid boolean enum value '%s'", value);
        }
        return new RjsfJson(RjsfJson::jString, value);
    }

    void applyRestriction(IPropertyTree &restriction, RjsfJson *schema, RjsfJson *ui, IPropertyTree *annotationOwner)
    {
        const char *base = restriction.queryProp("@base");
        if (base && isBuiltin(base))
            mapBuiltin(localName(base), schema, ui);
        else if (base)
        {
            IPropertyTree *baseType = findGlobal("simpleType", localName(base));
            if (baseType)
                applySimpleType(*baseType, schema, ui);
            else
                schema->setString("type", "string");
        }
        else
            schema->setString("type", "string");

        RjsfJson *typeNode = schema->queryMember("type");
        bool isNumericType = typeNode && (typeNode->isString("integer") || typeNode->isString("number"));

        static const struct { const char *facet; const char *keyword; bool numericOnly; } facets[] =
        {
            { "maxLength", "maxLength", false },
            { "minLength", "minLength", false },
            { "minInclusive", "minimum", true },
            { "maxInclusive", "maximum", true },
            { "minExclusive", "exclusiveMinimum", true },
            { "maxExclusive", "exclusiveMaximum", true },
        };
        for (const auto &f : facets)
        {
            if (f.numericOnly != isNumericType)
                continue;
            VStringBuffer xpath("%s/@value", f.facet);
            const char *value = restriction.queryProp(xpath);
            std::string number;
            if (!isEmptyString(value) && toJsonNumber(value, number))
                schema->setRaw(f.keyword, number.c_str());
        }
        const char *length = restriction.queryProp("length/@value");
        std::string lengthNumber;
        if (!isEmptyString(length) && toJsonNumber(length, lengthNumber))
        {
            schema->setRaw("minLength", lengthNumber.c_str());
            schema->setRaw("maxLength", lengthNumber.c_str());
        }
        const char *pattern = restriction.queryProp("pattern/@value");
        if (!isEmptyString(pattern))
            schema->setString("pattern", pattern);

        if (restriction.hasProp("enumeration"))
        {
            schema->remove("default");
            Owned<RjsfJson> values = RjsfJson::createArray();
            Owned<RjsfJson> choices = RjsfJson::createArray();
            bool hasDescriptions = false;
            Owned<IPropertyTreeIterator> enums = restriction.getElements("enumeration");
            ForEach(*enums)
            {
                const char *value = enums->query().queryProp("@value");
                if (!value)
                    value = "";
                values->append(enumValue(schema, value));

                const char *description = nullptr;
                if (annotationOwner && !strchr(value, '\''))
                {
                    VStringBuffer xpath("annotation/appinfo/item[@name='%s']/@description", value);
                    description = annotationOwner->queryProp(xpath);
                }
                RjsfJson *choice = choices->append(RjsfJson::createObject());
                choice->set("const", enumValue(schema, value));
                if (!isEmptyString(description))
                {
                    hasDescriptions = true;
                    VStringBuffer title("%s - %s", value, description);
                    choice->setString("title", title);
                }
                else
                    choice->setString("title", value);
            }
            if (hasDescriptions)
                schema->set("oneOf", choices.getClear());
            else
                schema->set("enum", values.getClear());
        }
    }

    void applySimpleType(IPropertyTree &simpleType, RjsfJson *schema, RjsfJson *ui)
    {
        if (simpleTypeDepth > 16)
        {
            schema->setString("type", "string");
            return;
        }
        simpleTypeDepth++;
        applySimpleTypeContent(simpleType, schema, ui);
        simpleTypeDepth--;
    }

    void applySimpleTypeContent(IPropertyTree &simpleType, RjsfJson *schema, RjsfJson *ui)
    {
        IPropertyTree *restriction = simpleType.queryPropTree("restriction");
        if (restriction)
            applyRestriction(*restriction, schema, ui, &simpleType);
        else if (simpleType.hasProp("list"))
        {
            //xsd:list is a whitespace separated string on the wire
            schema->setString("type", "string");
        }
        else
            schema->setString("type", "string");
    }

    // Returns a {$ref} to the named complex type, generating its definition on first use.
    RjsfJson *refComplexType(IPropertyTree &complexType, const char *name, Linked<RjsfJson> &typeUi)
    {
        std::string key(name);
        if (!definitions->queryMember(name) && inProgress.count(key) == 0)
        {
            inProgress.insert(key);
            Owned<RjsfJson> def = RjsfJson::createObject();
            Owned<RjsfJson> defUi = RjsfJson::createObject();
            VStringBuffer path("#/definitions/%s", name);
            buildObject(complexType, def, defUi, path);
            definitions->set(name, def.getClear());
            definitionUi[key].set(defUi);
            inProgress.erase(key);
        }
        auto found = definitionUi.find(key);
        if (found != definitionUi.end())
            typeUi.set(found->second);
        RjsfJson *ref = RjsfJson::createObject();
        VStringBuffer target("#/definitions/%s", name);
        ref->setString("$ref", target);
        return ref;
    }

    void applyFormAnnotation(IPropertyTree &element, RjsfJson *schema, RjsfJson *ui, const char *path)
    {
        const char *documentation = element.queryProp("annotation/documentation");
        if (!isEmptyString(documentation))
            ui->setString("ui:description", documentation);

        IPropertyTree *form = element.queryPropTree("annotation/appinfo/form");
        if (!form)
            return;

        const char *rows = form->queryProp("@formRows");
        if (!isEmptyString(rows) && isNumeric(rows))
        {
            if (atoi(rows) > 1)
            {
                ui->setString("ui:widget", "textarea");
                std::string rowsNumber;
                if (toJsonNumber(rows, rowsNumber))
                    ui->ensureObject("ui:options")->setRaw("rows", rowsNumber.c_str());
            }
        }
        if (form->hasProp("@collapsed"))
            ui->ensureObject("ui:options")->setBool("collapsed", form->getPropBool("@collapsed"));
        const char *optional = form->queryProp("@optional");
        if (!isEmptyString(optional))
            ui->ensureObject("ui:options")->setString("optional", optional);
        if (form->hasProp("@password"))
            ui->setString("ui:widget", "password");
        if (form->hasProp("@ui"))
            addUnsupported(path, "form_ui");
        if (form->hasProp("@html_head"))
            addUnsupported(path, "html_head");

        if (form->hasProp("select/option"))
        {
            Owned<RjsfJson> choices = RjsfJson::createArray();
            Owned<IPropertyTreeIterator> options = form->getElements("select/option");
            ForEach(*options)
            {
                IPropertyTree &option = options->query();
                const char *value = option.queryProp("@value");
                if (!value)
                    value = "";
                const char *title = option.queryProp("@name");
                RjsfJson *choice = choices->append(RjsfJson::createObject());
                choice->set("const", enumValue(schema, value));
                choice->setString("title", isEmptyString(title) ? value : title);
                if (option.hasProp("@selected") && !schema->queryMember("default"))
                    schema->set("default", enumValue(schema, value));
            }
            schema->remove("enum");
            schema->set("oneOf", choices.getClear());
        }
    }

    void applyDefault(const char *defaultValue, RjsfJson *schema, RjsfJson *ui)
    {
        RjsfJson *typeNode = schema->queryMember("type");
        if (typeNode && typeNode->isString("boolean"))
        {
            if (strieq(defaultValue, "true") || streq(defaultValue, "1"))
                schema->setBool("default", true);
            else if (strieq(defaultValue, "false") || streq(defaultValue, "0"))
                schema->setBool("default", false);
            return;
        }
        if (typeNode && (typeNode->isString("integer") || typeNode->isString("number")))
        {
            std::string number;
            if (!toJsonNumber(defaultValue, number))
                return;
            schema->setRaw("default", number.c_str());
        }
        else
        {
            if (isEmptyString(defaultValue))
                return;
            schema->setString("default", defaultValue);
        }
        ui->setString("ui:placeholder", defaultValue);
    }

    // Builds the schema for a single element (excluding the array wrapper for repeating elements).
    RjsfJson *buildElementType(IPropertyTree &element, Owned<RjsfJson> &ui, const char *path)
    {
        Owned<RjsfJson> schema = RjsfJson::createObject();
        IPropertyTree *inlineComplex = element.queryPropTree("complexType");
        IPropertyTree *inlineSimple = element.queryPropTree("simpleType");
        const char *type = element.queryProp("@type");
        if (inlineComplex)
            buildObject(*inlineComplex, schema, ui, path);
        else if (inlineSimple)
            applySimpleType(*inlineSimple, schema, ui);
        else if (type && isBuiltin(type))
            mapBuiltin(localName(type), schema, ui);
        else if (type)
        {
            const char *local = localName(type);
            IPropertyTree *complexType = findGlobal("complexType", local);
            IPropertyTree *simpleType = complexType ? nullptr : findGlobal("simpleType", local);
            if (complexType)
            {
                Linked<RjsfJson> typeUi;
                schema.setown(refComplexType(*complexType, local, typeUi));
                if (typeUi && !typeUi->isEmpty())
                    ui.set(typeUi);
            }
            else if (simpleType)
                applySimpleType(*simpleType, schema, ui);
            else
                schema->setString("type", "string");
        }
        else
            schema->setString("type", "string");
        return schema.getClear();
    }

    void addElement(IPropertyTree &_element, RjsfJson *properties, RjsfJson *required, RjsfJson *order, RjsfJson *objectUi, const char *parentPath, bool forceArray, bool optional)
    {
        IPropertyTree *element = &_element;
        const char *minOccurs = _element.queryProp("@minOccurs");
        const char *maxOccurs = _element.queryProp("@maxOccurs");
        const char *ref = _element.queryProp("@ref");
        if (ref)
        {
            element = findGlobal("element", localName(ref));
            if (!element)
                return;
        }
        const char *name = element->queryProp("@name");
        if (isEmptyString(name))
            return;

        VStringBuffer path("%s/%s", parentPath, name);
        Owned<RjsfJson> ui = RjsfJson::createObject();
        Owned<RjsfJson> schema = buildElementType(*element, ui, path);

        if (element->hasProp("annotation") || element->hasProp("@default"))
        {
            //ui may be shared with a named type's definition, so copy before modifying
            ui.setown(cloneShallow(ui));
            applyFormAnnotation(*element, schema, ui, path);
            if (element->hasProp("@default") && !schema->queryMember("$ref"))
                applyDefault(element->queryProp("@default"), schema, ui);
        }

        bool repeatingElement = !forceArray && isUnbounded(maxOccurs);
        if (forceArray || repeatingElement)
        {
            Owned<RjsfJson> array = RjsfJson::createObject();
            array->setString("type", "array");
            array->set("items", schema.getClear());
            if (repeatingElement)
            {
                std::string occurrence;
                if (toJsonOccurrence(minOccurs ? minOccurs : "1", occurrence))
                    array->setRaw("minItems", occurrence.c_str());
                if (!isEmptyString(maxOccurs) && !strieq(maxOccurs, "unbounded") &&
                    toJsonOccurrence(maxOccurs, occurrence))
                    array->setRaw("maxItems", occurrence.c_str());
            }
            schema.setown(array.getClear());
            if (!ui->isEmpty())
            {
                Owned<RjsfJson> arrayUi = RjsfJson::createObject();
                arrayUi->set("items", ui.getClear());
                ui.setown(arrayUi.getClear());
            }
        }

        properties->set(name, schema.getClear());
        order->appendString(name);
        if (!ui->isEmpty())
            objectUi->set(name, ui.getClear());

        bool isRequired = !optional && (minOccurs ? atoi(minOccurs) >= 1 : true);
        if (isRequired)
            required->appendString(name);
    }

    static RjsfJson *cloneShallow(RjsfJson *source)
    {
        RjsfJson *copy = RjsfJson::createObject();
        if (source)
            source->copyMembersTo(copy);
        return copy;
    }

    void addGroup(IPropertyTree &group, RjsfJson *schema, RjsfJson *properties, RjsfJson *required, RjsfJson *order, RjsfJson *ui, const char *path, bool forceArray, bool optional)
    {
        bool repeating = forceArray || isUnbounded(group.queryProp("@maxOccurs"));
        const char *groupMin = group.queryProp("@minOccurs");
        bool groupOptional = optional || (groupMin && atoi(groupMin) == 0);
        Owned<IPropertyTreeIterator> children = group.getElements("*");
        ForEach(*children)
        {
            IPropertyTree &child = children->query();
            const char *kind = child.queryName();
            if (streq(kind, "element"))
                addElement(child, properties, required, order, ui, path, repeating, groupOptional || repeating);
            else if (streq(kind, "sequence") || streq(kind, "all"))
                addGroup(child, schema, properties, required, order, ui, path, repeating, groupOptional);
            else if (streq(kind, "choice"))
                addChoice(child, schema, properties, required, order, ui, path, repeating, groupOptional);
            else if (streq(kind, "any"))
                addUnsupported(path, "xsd:any");
        }
    }

    void appendChoiceElementNames(IPropertyTree &branch, std::vector<std::string> &names)
    {
        const char *kind = branch.queryName();
        if (streq(kind, "element"))
        {
            IPropertyTree *element = &branch;
            const char *ref = branch.queryProp("@ref");
            if (ref)
            {
                element = findGlobal("element", localName(ref));
                if (!element)
                    return;
            }
            const char *name = element->queryProp("@name");
            if (!isEmptyString(name))
                names.emplace_back(name);
            return;
        }
        if (!streq(kind, "sequence") && !streq(kind, "all") && !streq(kind, "choice"))
            return;

        Owned<IPropertyTreeIterator> children = branch.getElements("*");
        ForEach(*children)
            appendChoiceElementNames(children->query(), names);
    }

    void addChoice(IPropertyTree &choice, RjsfJson *schema, RjsfJson *properties, RjsfJson *required, RjsfJson *order, RjsfJson *ui, const char *path, bool forceArray, bool optional)
    {
        const char *choiceMin = choice.queryProp("@minOccurs");
        optional = optional || (choiceMin && atoi(choiceMin) == 0);
        bool repeating = forceArray || isUnbounded(choice.queryProp("@maxOccurs"));
        if (repeating || schema->queryMember("oneOf"))
        {
            //A repeating (or second) choice cannot be expressed as a single oneOf - expose every branch as optional
            addGroup(choice, schema, properties, required, order, ui, path, repeating, true);
            return;
        }

        Owned<RjsfJson> branches = RjsfJson::createArray();
        std::vector<std::string> branchNames;
        Owned<IPropertyTreeIterator> children = choice.getElements("*");
        ForEach(*children)
        {
            IPropertyTree &child = children->query();
            const char *kind = child.queryName();
            if (!streq(kind, "element") && !streq(kind, "sequence") && !streq(kind, "all") && !streq(kind, "choice"))
                continue;

            Owned<RjsfJson> branch = RjsfJson::createObject();
            const char *name = nullptr;
            if (streq(kind, "element"))
            {
                const char *ref = child.queryProp("@ref");
                name = ref ? localName(ref) : child.queryProp("@name");
                if (isEmptyString(name))
                    continue;
                branch->setString("title", name);
            }
            RjsfJson *branchProps = branch->set("properties", RjsfJson::createObject());
            Owned<RjsfJson> branchRequired = RjsfJson::createArray();
            Owned<RjsfJson> branchOrder = RjsfJson::createArray();
            if (streq(kind, "element"))
            {
                addElement(child, branchProps, branchRequired, branchOrder, ui, path, false, false);
                if (!branchRequired->size())
                    branchRequired->appendString(name);
            }
            else
            {
                if (streq(kind, "choice"))
                    addChoice(child, branch, branchProps, branchRequired, branchOrder, ui, path, false, false);
                else
                    addGroup(child, branch, branchProps, branchRequired, branchOrder, ui, path, false, false);
            }
            branch->set("required", branchRequired.getClear());
            branches->append(branch.getClear());
            appendChoiceElementNames(child, branchNames);
        }
        if (optional && !branchNames.empty())
        {
            Owned<RjsfJson> noChoice = RjsfJson::createObject();
            noChoice->setString("title", "None");
            Owned<RjsfJson> notSchema = RjsfJson::createObject();
            Owned<RjsfJson> anyOf = RjsfJson::createArray();
            for (const auto &name : branchNames)
            {
                Owned<RjsfJson> alternative = RjsfJson::createObject();
                Owned<RjsfJson> alternativeRequired = RjsfJson::createArray();
                alternativeRequired->appendString(name.c_str());
                alternative->set("required", alternativeRequired.getClear());
                anyOf->append(alternative.getClear());
            }
            notSchema->set("anyOf", anyOf.getClear());
            noChoice->set("not", notSchema.getClear());
            branches->append(noChoice.getClear());
        }
        if (!branches->isEmpty())
            schema->set("oneOf", branches.getClear());
    }

    void addContent(IPropertyTree &complexType, RjsfJson *schema, RjsfJson *properties, RjsfJson *required, RjsfJson *order, RjsfJson *ui, const char *path, unsigned depth)
    {
        if (depth > 32)
        {
            UWARNLOG("Maximum RJSF schema expansion depth exceeded at %s (depth %u)", path ? path : "", depth);
            return;
        }
        Owned<IPropertyTreeIterator> children = complexType.getElements("*");
        ForEach(*children)
        {
            IPropertyTree &child = children->query();
            const char *kind = child.queryName();
            if (streq(kind, "all") || streq(kind, "sequence"))
                addGroup(child, schema, properties, required, order, ui, path, false, false);
            else if (streq(kind, "choice"))
                addChoice(child, schema, properties, required, order, ui, path, false, false);
            else if (streq(kind, "complexContent"))
            {
                IPropertyTree *derivation = child.queryPropTree("extension");
                if (!derivation)
                    derivation = child.queryPropTree("restriction");
                if (!derivation)
                    continue;
                const char *base = derivation->queryProp("@base");
                if (base && !isBuiltin(base))
                {
                    IPropertyTree *baseType = findGlobal("complexType", localName(base));
                    if (baseType && baseType != &complexType)
                        addContent(*baseType, schema, properties, required, order, ui, path, depth + 1);
                }
                addContent(*derivation, schema, properties, required, order, ui, path, depth + 1);
            }
            else if (streq(kind, "simpleContent"))
                addUnsupported(path, "xsd:simpleContent");
            else if (streq(kind, "attribute") || streq(kind, "attributeGroup"))
            {
                const char *attrName = child.queryProp("@name");
                VStringBuffer attrPath("%s/@%s", path ? path : "", attrName ? attrName : "");
                addUnsupported(attrPath, "xsd:attribute");
            }
        }
    }

    void buildObject(IPropertyTree &complexType, RjsfJson *schema, Owned<RjsfJson> &ui, const char *path)
    {
        schema->setString("type", "object");
        Owned<RjsfJson> properties = RjsfJson::createObject();
        Owned<RjsfJson> required = RjsfJson::createArray();
        Owned<RjsfJson> order = RjsfJson::createArray();
        Owned<RjsfJson> objectUi = RjsfJson::createObject();
        addContent(complexType, schema, properties, required, order, objectUi, path, 0);

        RjsfJson *oneOf = schema->queryMember("oneOf");
        if (oneOf)
        {
            //Keep oneOf after the properties so the generated JSON reads naturally
            Linked<RjsfJson> keep(oneOf);
            schema->remove("oneOf");
            schema->set("properties", properties.getClear());
            if (!required->isEmpty())
                schema->set("required", required.getClear());
            schema->setLinked("oneOf", keep);
        }
        else
        {
            schema->set("properties", properties.getClear());
            if (!required->isEmpty())
                schema->set("required", required.getClear());
        }

        if (order->size() > 1)
        {
            order->appendString("*");
            objectUi->set("ui:order", order.getClear());
        }
        //Merge in any hints already gathered for this element.
        if (ui && !ui->isEmpty())
            ui->copyMembersTo(objectUi);
        ui.setown(objectUi.getClear());
    }

    Owned<IPropertyTree> schemaRoot;
    std::set<std::string> xsdPrefixes;
    Owned<RjsfJson> definitions;
    Owned<RjsfJson> unsupported;
    std::map<std::string, Linked<RjsfJson>> definitionUi;
    std::set<std::string> inProgress;
    unsigned simpleTypeDepth = 0;
};

} // namespace

void xsdToRjsf(const char *xsd, const char *requestElement, StringBuffer &schemaJson, StringBuffer &uiSchemaJson, StringBuffer &unsupportedJson, const char *alternateElement)
{
    CXsdToRjsf converter(xsd);
    converter.convert(requestElement, alternateElement, schemaJson, uiSchemaJson, unsupportedJson);
}

static void appendOptionalString(StringBuffer &out, const char *name, const char *value)
{
    if (isEmptyString(value))
        return;
    appendJSONValue(out, name, value);
}

StringBuffer &buildRjsfEnvelope(StringBuffer &out, const char *xsd, const RjsfFormInfo &info)
{
    StringBuffer schema, uiSchema, unsupported;
    xsdToRjsf(xsd, info.requestElement.str(), schema, uiSchema, unsupported, info.requestLabel.str());

    out.append('{');
    appendJSONValue(out, "service", info.service.str());
    appendOptionalString(out, "method", info.method.str());
    appendOptionalString(out, "version", info.version.str());
    appendOptionalString(out, "requestRoot", info.requestRoot.str());
    appendOptionalString(out, "soapRoot", info.soapRoot.str());
    appendOptionalString(out, "operationNamespace", info.operationNamespace.str());
    appendOptionalString(out, "requestLabel", info.requestLabel.str());
    appendOptionalString(out, "description", info.description.str());
    appendOptionalString(out, "help", info.help.str());
    if (!info.submitUrl.isEmpty())
    {
        appendJSONName(out, "submit").append('{');
        appendJSONValue(out, "url", info.submitUrl.str());
        appendJSONValue(out, "method", info.submitMethod.isEmpty() ? "POST" : info.submitMethod.str());
        out.append('}');
    }
    appendJSONName(out, "schema");
    out.append(schema);
    appendJSONName(out, "uiSchema");
    out.append(uiSchema);
    appendJSONName(out, "unsupported");
    out.append(unsupported);
    out.append('}');
    return out;
}

#ifdef _USE_CPPUNIT
#include <cppunit/extensions/HelperMacros.h>

#define XSD_HEADER "<?xml version=\"1.0\" encoding=\"UTF-8\"?><xsd:schema xmlns:xsd=\"http://www.w3.org/2001/XMLSchema\" xmlns:tns=\"urn:test\" targetNamespace=\"urn:test\">"
#define XSD_FOOTER "</xsd:schema>"

class RjsfSchemaTest : public CppUnit::TestFixture
{
    CPPUNIT_TEST_SUITE(RjsfSchemaTest);
        CPPUNIT_TEST(testEspTypes);
        CPPUNIT_TEST(test64BitIntegers);
        CPPUNIT_TEST(test64BitIntegerEnums);
        CPPUNIT_TEST(testNestedArraysAndBase64);
        CPPUNIT_TEST(testOccurrenceBounds);
        CPPUNIT_TEST(testAnnotations);
        CPPUNIT_TEST(testTypedEnums);
        CPPUNIT_TEST(testRecursiveType);
        CPPUNIT_TEST(testChoice);
        CPPUNIT_TEST(testNestedChoiceGroups);
        CPPUNIT_TEST(testDirectNestedChoice);
        CPPUNIT_TEST(testOptionalChoice);
        CPPUNIT_TEST(testEscaping);
        CPPUNIT_TEST(testMissingElement);
        CPPUNIT_TEST(testAlternateElement);
        CPPUNIT_TEST(testEnvelope);
    CPPUNIT_TEST_SUITE_END();

protected:
    void convert(const char *xsd, const char *element, StringBuffer &schema, StringBuffer &ui, StringBuffer &unsupported)
    {
        xsdToRjsf(xsd, element, schema, ui, unsupported);
    }

    std::string compactJson(const char *json)
    {
        std::string compact;
        bool inString = false;
        bool escaped = false;
        for (const char *p = json; *p; ++p)
        {
            if (!inString && (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n'))
                continue;
            compact.push_back(*p);
            if (inString && escaped)
                escaped = false;
            else if (inString && *p == '\\')
                escaped = true;
            else if (*p == '"')
                inString = !inString;
        }
        return compact;
    }

    void assertContains(const char *haystack, const char *needle)
    {
        if (compactJson(haystack).find(compactJson(needle)) == std::string::npos)
        {
            VStringBuffer msg("Expected to find '%s' in '%s'", needle, haystack);
            CPPUNIT_FAIL(msg.str());
        }
    }

    void assertNotContains(const char *haystack, const char *needle)
    {
        if (compactJson(haystack).find(compactJson(needle)) != std::string::npos)
        {
            VStringBuffer msg("Did not expect '%s' in '%s'", needle, haystack);
            CPPUNIT_FAIL(msg.str());
        }
    }

    void testEspTypes()
    {
        const char *xsd = XSD_HEADER
            "<xsd:simpleType name=\"WUProtectFilter\"><xsd:restriction base=\"xsd:string\">"
                "<xsd:enumeration value=\"All\"/><xsd:enumeration value=\"Protected\"/></xsd:restriction></xsd:simpleType>"
            "<xsd:complexType name=\"ApplicationValue\"><xsd:all>"
                "<xsd:element minOccurs=\"0\" name=\"Name\" type=\"xsd:string\"/></xsd:all></xsd:complexType>"
            "<xsd:complexType name=\"ArrayOfApplicationValue\"><xsd:sequence>"
                "<xsd:element minOccurs=\"0\" maxOccurs=\"unbounded\" name=\"ApplicationValue\" type=\"tns:ApplicationValue\"/>"
            "</xsd:sequence></xsd:complexType>"
            "<xsd:complexType name=\"EspStringArray\"><xsd:sequence>"
                "<xsd:element name=\"Item\" type=\"xsd:string\" minOccurs=\"0\" maxOccurs=\"unbounded\"/></xsd:sequence></xsd:complexType>"
            "<xsd:element name=\"WUQuery\"><xsd:complexType><xsd:all>"
                "<xsd:element name=\"Wuid\" type=\"xsd:string\"/>"
                "<xsd:element minOccurs=\"0\" name=\"PageSize\" type=\"xsd:long\" default=\"25\"/>"
                "<xsd:element minOccurs=\"0\" name=\"Cost\" type=\"xsd:double\"/>"
                "<xsd:element minOccurs=\"0\" name=\"Count\" type=\"xsd:unsignedInt\"/>"
                "<xsd:element minOccurs=\"0\" name=\"Descending\" type=\"xsd:boolean\" default=\"false\"/>"
                "<xsd:element minOccurs=\"0\" name=\"When\" type=\"xsd:dateTime\"/>"
                "<xsd:element minOccurs=\"0\" name=\"Protected\" type=\"tns:WUProtectFilter\" default=\"All\"/>"
                "<xsd:element minOccurs=\"0\" name=\"ApplicationValues\" type=\"tns:ArrayOfApplicationValue\"/>"
                "<xsd:element minOccurs=\"0\" name=\"Names\" type=\"tns:EspStringArray\"/>"
            "</xsd:all></xsd:complexType></xsd:element>"
            XSD_FOOTER;
        StringBuffer schema, ui, unsupported;
        convert(xsd, "WUQuery", schema, ui, unsupported);
        assertContains(schema, "\"$schema\":\"http://json-schema.org/draft-07/schema#\"");
        assertContains(schema, "\"Wuid\":{\"type\":\"string\"}");
        assertContains(schema, "\"PageSize\":{\"type\":\"string\",\"pattern\":\"^[+-]?[0-9]+$\",\"x-hpcc-numeric-string\":true,\"default\":\"25\"}");
        assertContains(schema, "\"Cost\":{\"type\":\"number\"}");
        assertContains(schema, "\"Count\":{\"type\":\"integer\",\"minimum\":0}");
        assertContains(schema, "\"Descending\":{\"type\":\"boolean\",\"default\":false}");
        assertContains(schema, "\"When\":{\"type\":\"string\",\"format\":\"date-time\"}");
        assertContains(schema, "\"Protected\":{\"type\":\"string\",\"enum\":[\"All\",\"Protected\"],\"default\":\"All\"}");
        assertContains(schema, "\"ApplicationValues\":{\"$ref\":\"#/definitions/ArrayOfApplicationValue\"}");
        assertContains(schema, "\"ArrayOfApplicationValue\":{\"type\":\"object\",\"properties\":{\"ApplicationValue\":{\"type\":\"array\",\"items\":{\"$ref\":\"#/definitions/ApplicationValue\"},\"minItems\":0}}}");
        assertContains(schema, "\"EspStringArray\":{\"type\":\"object\",\"properties\":{\"Item\":{\"type\":\"array\",\"items\":{\"type\":\"string\"},\"minItems\":0}}}");
        //Only elements without minOccurs="0" are required
        assertContains(schema, "\"required\":[\"Wuid\"]");
        assertContains(ui, "\"PageSize\":{\"ui:placeholder\":\"25\"}");
        assertContains(ui, "\"ui:order\":[\"Wuid\",\"PageSize\",\"Cost\",\"Count\",\"Descending\",\"When\",\"Protected\",\"ApplicationValues\",\"Names\",\"*\"]");
        CPPUNIT_ASSERT_EQUAL(compactJson("[]"), compactJson(unsupported.str()));
    }

    void testTypedEnums()
    {
        const char *xsd = XSD_HEADER
            "<xsd:simpleType name=\"Mode\"><xsd:annotation><xsd:appinfo>"
                "<item name=\"0\" description=\"Inactive\"/></xsd:appinfo></xsd:annotation>"
                "<xsd:restriction base=\"xsd:int\"><xsd:enumeration value=\"0\"/><xsd:enumeration value=\"1\"/></xsd:restriction></xsd:simpleType>"
            "<xsd:simpleType name=\"Amount\"><xsd:restriction base=\"xsd:decimal\">"
                "<xsd:enumeration value=\"1.5\"/><xsd:enumeration value=\"2.5\"/></xsd:restriction></xsd:simpleType>"
            "<xsd:simpleType name=\"NumericEnum\"><xsd:restriction base=\"xsd:int\">"
                "<xsd:enumeration value=\"+01\"/><xsd:enumeration value=\"02\"/></xsd:restriction></xsd:simpleType>"
            "<xsd:simpleType name=\"Flag\"><xsd:restriction base=\"xsd:boolean\">"
                "<xsd:enumeration value=\"0\"/><xsd:enumeration value=\"true\"/></xsd:restriction></xsd:simpleType>"
            "<xsd:element name=\"Req\"><xsd:complexType><xsd:all>"
                "<xsd:element name=\"Activate\" type=\"tns:Mode\" default=\"1\"/>"
                "<xsd:element name=\"Amount\" type=\"tns:Amount\"/>"
                "<xsd:element name=\"NumericEnum\" type=\"tns:NumericEnum\"/>"
                "<xsd:element name=\"PlusDefault\" type=\"xsd:int\" default=\"+1\"/>"
                "<xsd:element name=\"ZeroDefault\" type=\"xsd:int\" default=\"01\"/>"
                "<xsd:element name=\"Flag\" type=\"tns:Flag\"/>"
                "<xsd:element name=\"Pick\" type=\"xsd:int\"><xsd:annotation><xsd:appinfo><form><select>"
                    "<option value=\"0\" name=\"Zero\"/><option value=\"2\" name=\"Two\" selected=\"1\"/>"
                "</select></form></xsd:appinfo></xsd:annotation></xsd:element>"
                "<xsd:element name=\"Text\" type=\"xsd:string\"><xsd:annotation><xsd:appinfo><form><select>"
                    "<option value=\"1\" name=\"One\" selected=\"1\"/>"
                "</select></form></xsd:appinfo></xsd:annotation></xsd:element>"
            "</xsd:all></xsd:complexType></xsd:element>" XSD_FOOTER;
        StringBuffer schema, ui, unsupported;
        convert(xsd, "Req", schema, ui, unsupported);
        assertContains(schema, "\"Activate\":{\"type\":\"integer\",\"oneOf\":[{\"const\":0,\"title\":\"0 - Inactive\"},{\"const\":1,\"title\":\"1\"}],\"default\":1}");
        assertContains(schema, "\"Amount\":{\"type\":\"number\",\"enum\":[1.5,2.5]}");
        assertContains(schema, "\"NumericEnum\":{\"type\":\"integer\",\"enum\":[1,2]}");
        assertContains(schema, "\"PlusDefault\":{\"type\":\"integer\",\"default\":1}");
        assertContains(schema, "\"ZeroDefault\":{\"type\":\"integer\",\"default\":1}");
        assertContains(schema, "\"Flag\":{\"type\":\"boolean\",\"enum\":[false,true]}");
        assertContains(schema, "\"Pick\":{\"type\":\"integer\",\"default\":2,\"oneOf\":[{\"const\":0,\"title\":\"Zero\"},{\"const\":2,\"title\":\"Two\"}]}");
        assertContains(schema, "\"Text\":{\"type\":\"string\",\"default\":\"1\",\"oneOf\":[{\"const\":\"1\",\"title\":\"One\"}]}");
    }

    void test64BitIntegers()
    {
        const char *xsd = XSD_HEADER
            "<xsd:element name=\"Req\"><xsd:complexType><xsd:all>"
                "<xsd:element name=\"Offset\" type=\"xsd:long\" default=\"9007199254740993\"/>"
                "<xsd:element name=\"UnsignedOffset\" type=\"xsd:unsignedLong\"/>"
            "</xsd:all></xsd:complexType></xsd:element>"
            XSD_FOOTER;
        StringBuffer schema, ui, unsupported;
        convert(xsd, "Req", schema, ui, unsupported);
        assertContains(schema, "\"Offset\":{\"type\":\"string\",\"pattern\":\"^[+-]?[0-9]+$\",\"x-hpcc-numeric-string\":true,\"default\":\"9007199254740993\"}");
        assertContains(schema, "\"UnsignedOffset\":{\"type\":\"string\",\"pattern\":\"^\\\\+?[0-9]+$\",\"x-hpcc-numeric-string\":true,\"default\":\"0\"}");
    }

    void test64BitIntegerEnums()
    {
        const char *xsd = XSD_HEADER
            "<xsd:simpleType name=\"RestrictedLong\"><xsd:restriction base=\"xsd:long\">"
                "<xsd:enumeration value=\"1\"/><xsd:enumeration value=\"2\"/>"
            "</xsd:restriction></xsd:simpleType>"
            "<xsd:element name=\"Req\"><xsd:complexType><xsd:all>"
                "<xsd:element name=\"Restricted\" type=\"tns:RestrictedLong\"/>"
                "<xsd:element name=\"Explicit\" type=\"tns:RestrictedLong\" default=\"2\"/>"
            "</xsd:all></xsd:complexType></xsd:element>"
            XSD_FOOTER;
        StringBuffer schema, ui, unsupported;
        convert(xsd, "Req", schema, ui, unsupported);
        assertContains(schema, "\"Restricted\":{\"type\":\"string\",\"pattern\":\"^[+-]?[0-9]+$\",\"x-hpcc-numeric-string\":true,\"enum\":[\"1\",\"2\"]}");
        assertContains(schema, "\"Explicit\":{\"type\":\"string\",\"pattern\":\"^[+-]?[0-9]+$\",\"x-hpcc-numeric-string\":true,\"enum\":[\"1\",\"2\"],\"default\":\"2\"}");
        assertNotContains(schema, "\"default\":\"0\"");
    }

    void testNestedArraysAndBase64()
    {
        const char *xsd = XSD_HEADER
            "<xsd:simpleType name=\"string10\"><xsd:restriction base=\"xsd:string\"><xsd:maxLength value=\"10\"/></xsd:restriction></xsd:simpleType>"
            "<xsd:simpleType name=\"RawDataFile\"><xsd:restriction base=\"xsd:base64Binary\"/></xsd:simpleType>"
            "<xsd:complexType name=\"t_peepsDatasetRow\"><xsd:sequence>"
                "<xsd:element minOccurs=\"0\" name=\"first\" type=\"tns:string10\"/>"
                "<xsd:element minOccurs=\"0\" name=\"zip\" type=\"xsd:integer\"/></xsd:sequence></xsd:complexType>"
            "<xsd:complexType name=\"t_peepsDataset\"><xsd:sequence minOccurs=\"0\" maxOccurs=\"unbounded\">"
                "<xsd:element minOccurs=\"0\" type=\"tns:t_peepsDatasetRow\" name=\"Row\"/></xsd:sequence></xsd:complexType>"
            "<xsd:element name=\"echoRequest\"><xsd:complexType><xsd:all>"
                "<xsd:element minOccurs=\"0\" maxOccurs=\"1\" name=\"peeps\" type=\"tns:t_peepsDataset\"/>"
                "<xsd:element minOccurs=\"0\" maxOccurs=\"1\" name=\"raw\" type=\"tns:RawDataFile\"/>"
            "</xsd:all></xsd:complexType></xsd:element>"
            XSD_FOOTER;
        StringBuffer schema, ui, unsupported;
        convert(xsd, "echoRequest", schema, ui, unsupported);
        assertContains(schema, "\"t_peepsDataset\":{\"type\":\"object\",\"properties\":{\"Row\":{\"type\":\"array\",\"items\":{\"$ref\":\"#/definitions/t_peepsDatasetRow\"}}}}");
        assertContains(schema, "\"first\":{\"type\":\"string\",\"maxLength\":10}");
        assertContains(schema, "\"zip\":{\"type\":\"integer\"}");
        assertContains(schema, "\"raw\":{\"type\":\"string\",\"format\":\"data-url\"}");
        assertNotContains(schema, "\"required\"");
    }

    void testOccurrenceBounds()
    {
        const char *xsd = XSD_HEADER
            "<xsd:element name=\"Req\"><xsd:complexType><xsd:sequence>"
                "<xsd:element name=\"Bounded\" type=\"xsd:string\" minOccurs=\"2\" maxOccurs=\"3\"/>"
                "<xsd:element name=\"Unbounded\" type=\"xsd:string\" minOccurs=\"0\" maxOccurs=\"unbounded\"/>"
            "</xsd:sequence></xsd:complexType></xsd:element>"
            XSD_FOOTER;
        StringBuffer schema, ui, unsupported;
        convert(xsd, "Req", schema, ui, unsupported);
        assertContains(schema, "\"Bounded\":{\"type\":\"array\",\"items\":{\"type\":\"string\"},\"minItems\":2,\"maxItems\":3}");
        assertContains(schema, "\"Unbounded\":{\"type\":\"array\",\"items\":{\"type\":\"string\"},\"minItems\":0}");
        assertNotContains(schema, "\"Unbounded\":{\"type\":\"array\",\"items\":{\"type\":\"string\"},\"minItems\":0,\"maxItems\"");
    }

    void testAnnotations()
    {
        const char *xsd = XSD_HEADER
            "<xsd:simpleType name=\"SortBy\"><xsd:annotation><xsd:appinfo>"
                "<item name=\"Name\" description=\"By name\"/></xsd:appinfo></xsd:annotation>"
                "<xsd:restriction base=\"xsd:string\"><xsd:enumeration value=\"Name\"/><xsd:enumeration value=\"Size\"/></xsd:restriction></xsd:simpleType>"
            "<xsd:element name=\"Req\"><xsd:complexType><xsd:all>"
                "<xsd:element minOccurs=\"0\" name=\"Text\" type=\"xsd:string\"><xsd:annotation><xsd:appinfo>"
                    "<form formRows=\"10\" formCols=\"80\" collapsed=\"true\" optional=\"feature\"/></xsd:appinfo></xsd:annotation></xsd:element>"
                "<xsd:element minOccurs=\"0\" name=\"Secret\" type=\"xsd:string\"><xsd:annotation><xsd:appinfo>"
                    "<form password='1'/></xsd:appinfo></xsd:annotation></xsd:element>"
                "<xsd:element minOccurs=\"0\" name=\"Pick\" type=\"xsd:string\"><xsd:annotation><xsd:appinfo>"
                    "<form><select><option value=\"a\" name=\"Alpha\"/><option value=\"b\" name=\"Beta\" selected=\"1\"/></select></form>"
                    "</xsd:appinfo></xsd:annotation></xsd:element>"
                "<xsd:element minOccurs=\"0\" name=\"Html\" type=\"xsd:string\"><xsd:annotation><xsd:appinfo>"
                    "<form ui=\"&lt;b&gt;x&lt;/b&gt;\" html_head=\"&lt;script/&gt;\"/></xsd:appinfo></xsd:annotation></xsd:element>"
                "<xsd:element minOccurs=\"0\" name=\"Sort\" type=\"tns:SortBy\"/>"
            "</xsd:all></xsd:complexType></xsd:element>"
            XSD_FOOTER;
        StringBuffer schema, ui, unsupported;
        convert(xsd, "Req", schema, ui, unsupported);
        assertContains(ui, "\"Text\":{\"ui:widget\":\"textarea\",\"ui:options\":{\"rows\":10,\"collapsed\":true,\"optional\":\"feature\"}}");
        assertContains(ui, "\"Secret\":{\"ui:widget\":\"password\"}");
        assertContains(schema, "\"Pick\":{\"type\":\"string\",\"default\":\"b\",\"oneOf\":[{\"const\":\"a\",\"title\":\"Alpha\"},{\"const\":\"b\",\"title\":\"Beta\"}]}");
        assertContains(schema, "\"Sort\":{\"type\":\"string\",\"oneOf\":[{\"const\":\"Name\",\"title\":\"Name - By name\"},{\"const\":\"Size\",\"title\":\"Size\"}]}");
        CPPUNIT_ASSERT_EQUAL(compactJson("[{\"path\":\"/Html\",\"hint\":\"form_ui\"},{\"path\":\"/Html\",\"hint\":\"html_head\"}]"), compactJson(unsupported.str()));
    }

    void testRecursiveType()
    {
        const char *xsd = XSD_HEADER
            "<xsd:complexType name=\"Node\"><xsd:sequence>"
                "<xsd:element minOccurs=\"0\" name=\"Name\" type=\"xsd:string\"/>"
                "<xsd:element minOccurs=\"0\" maxOccurs=\"unbounded\" name=\"Child\" type=\"tns:Node\"/>"
            "</xsd:sequence></xsd:complexType>"
            "<xsd:element name=\"Tree\" type=\"tns:Node\"/>"
            XSD_FOOTER;
        StringBuffer schema, ui, unsupported;
        convert(xsd, "Tree", schema, ui, unsupported);
        assertContains(schema, "\"Child\":{\"type\":\"array\",\"items\":{\"$ref\":\"#/definitions/Node\"},\"minItems\":0}");
        assertContains(schema, "\"definitions\":{\"Node\":{\"type\":\"object\"");
    }

    void testChoice()
    {
        const char *xsd = XSD_HEADER
            "<xsd:element name=\"Req\"><xsd:complexType><xsd:sequence>"
                "<xsd:element name=\"Always\" type=\"xsd:string\"/>"
                "<xsd:choice><xsd:element name=\"ById\" type=\"xsd:int\"/><xsd:element name=\"ByName\" type=\"xsd:string\"/></xsd:choice>"
            "</xsd:sequence></xsd:complexType></xsd:element>"
            XSD_FOOTER;
        StringBuffer schema, ui, unsupported;
        convert(xsd, "Req", schema, ui, unsupported);
        assertContains(schema, "\"properties\":{\"Always\":{\"type\":\"string\"}},\"required\":[\"Always\"],\"oneOf\":[{\"title\":\"ById\",\"properties\":{\"ById\":{\"type\":\"integer\"}},\"required\":[\"ById\"]},{\"title\":\"ByName\",\"properties\":{\"ByName\":{\"type\":\"string\"}},\"required\":[\"ByName\"]}]");
    }

    void testNestedChoiceGroups()
    {
        const char *xsd = XSD_HEADER
            "<xsd:element name=\"Req\"><xsd:complexType><xsd:sequence>"
                "<xsd:choice minOccurs=\"0\">"
                    "<xsd:sequence><xsd:element name=\"ById\" type=\"xsd:int\"/><xsd:element name=\"Source\" type=\"xsd:string\"/></xsd:sequence>"
                    "<xsd:all><xsd:element name=\"ByName\" type=\"xsd:string\"/><xsd:element name=\"Exact\" type=\"xsd:boolean\"/></xsd:all>"
                "</xsd:choice>"
            "</xsd:sequence></xsd:complexType></xsd:element>"
            XSD_FOOTER;
        StringBuffer schema, ui, unsupported;
        convert(xsd, "Req", schema, ui, unsupported);
        assertContains(schema, "\"oneOf\":[{\"properties\":{\"ById\":{\"type\":\"integer\"},\"Source\":{\"type\":\"string\"}},\"required\":[\"ById\",\"Source\"]},{\"properties\":{\"ByName\":{\"type\":\"string\"},\"Exact\":{\"type\":\"boolean\"}},\"required\":[\"ByName\",\"Exact\"]},{\"title\":\"None\",\"not\":{\"anyOf\":[{\"required\":[\"ById\"]},{\"required\":[\"Source\"]},{\"required\":[\"ByName\"]},{\"required\":[\"Exact\"]}]}}]");
    }

    void testDirectNestedChoice()
    {
        const char *xsd = XSD_HEADER
            "<xsd:element name=\"Req\"><xsd:complexType><xsd:sequence>"
                "<xsd:choice>"
                    "<xsd:choice><xsd:element name=\"ById\" type=\"xsd:int\"/><xsd:element name=\"ByName\" type=\"xsd:string\"/></xsd:choice>"
                    "<xsd:element name=\"ByToken\" type=\"xsd:string\"/>"
                "</xsd:choice>"
            "</xsd:sequence></xsd:complexType></xsd:element>"
            XSD_FOOTER;
        StringBuffer schema, ui, unsupported;
        convert(xsd, "Req", schema, ui, unsupported);
        assertContains(schema, "\"oneOf\":[{\"properties\":{},\"oneOf\":[{\"title\":\"ById\",\"properties\":{\"ById\":{\"type\":\"integer\"}},\"required\":[\"ById\"]},{\"title\":\"ByName\",\"properties\":{\"ByName\":{\"type\":\"string\"}},\"required\":[\"ByName\"]}],\"required\":[]},{\"title\":\"ByToken\",\"properties\":{\"ByToken\":{\"type\":\"string\"}},\"required\":[\"ByToken\"]}]");
    }

    void testOptionalChoice()
    {
        const char *xsd = XSD_HEADER
            "<xsd:element name=\"Req\"><xsd:complexType><xsd:sequence>"
                "<xsd:choice minOccurs=\"0\"><xsd:element name=\"ById\" type=\"xsd:int\"/><xsd:element name=\"ByName\" type=\"xsd:string\"/></xsd:choice>"
            "</xsd:sequence></xsd:complexType></xsd:element>"
            XSD_FOOTER;
        StringBuffer schema, ui, unsupported;
        convert(xsd, "Req", schema, ui, unsupported);
        assertContains(schema, "\"oneOf\":[{\"title\":\"ById\",\"properties\":{\"ById\":{\"type\":\"integer\"}},\"required\":[\"ById\"]},{\"title\":\"ByName\",\"properties\":{\"ByName\":{\"type\":\"string\"}},\"required\":[\"ByName\"]},{\"title\":\"None\",\"not\":{\"anyOf\":[{\"required\":[\"ById\"]},{\"required\":[\"ByName\"]}]}}]");
    }

    void testEscaping()
    {
        const char *xsd = XSD_HEADER
            "<xsd:element name=\"Req\"><xsd:complexType><xsd:all>"
                "<xsd:element minOccurs=\"0\" name=\"Q\" type=\"xsd:string\" default=\"a &quot;b&quot; \\ c\"/>"
            "</xsd:all></xsd:complexType></xsd:element>"
            XSD_FOOTER;
        StringBuffer schema, ui, unsupported;
        convert(xsd, "Req", schema, ui, unsupported);
        assertContains(schema, "\"default\":\"a \\\"b\\\" \\\\ c\"");
    }

    void testMissingElement()
    {
        StringBuffer schema, ui, unsupported;
        bool threw = false;
        try
        {
            convert(XSD_HEADER XSD_FOOTER, "Nope", schema, ui, unsupported);
        }
        catch (IException *e)
        {
            threw = true;
            e->Release();
        }
        CPPUNIT_ASSERT(threw);
    }

    void testAlternateElement()
    {
        const char *xsd = XSD_HEADER
            "<xsd:element name=\"GroupRequest\"><xsd:complexType><xsd:all>"
                "<xsd:element name=\"Name\" type=\"xsd:string\"/>"
            "</xsd:all></xsd:complexType></xsd:element>"
            XSD_FOOTER;
        StringBuffer schema, ui, unsupported;
        xsdToRjsf(xsd, "Groups", schema, ui, unsupported, "GroupRequest");
        assertContains(schema, "\"Name\":{\"type\":\"string\"}");
    }

    void testEnvelope()
    {
        const char *xsd = XSD_HEADER
            "<xsd:element name=\"Echo\"><xsd:complexType><xsd:all><xsd:element minOccurs=\"0\" name=\"In\" type=\"xsd:string\"/></xsd:all></xsd:complexType></xsd:element>"
            XSD_FOOTER;
        RjsfFormInfo info;
        info.service.set("WsTest");
        info.method.set("Echo");
        info.version.set("1.01");
        info.requestElement.set("Echo");
        info.requestRoot.set("Echo");
        info.operationNamespace.set("urn:test:echo");
        info.description.set("Say \"hi\"");
        info.submitUrl.set("/WsTest/Echo.json");
        StringBuffer out;
        buildRjsfEnvelope(out, xsd, info);
        assertContains(out, "{\"service\":\"WsTest\",\"method\":\"Echo\",\"version\":\"1.01\",\"requestRoot\":\"Echo\",\"operationNamespace\":\"urn:test:echo\",\"description\":\"Say \\\"hi\\\"\"");
        assertContains(out, "\"submit\":{\"url\":\"/WsTest/Echo.json\",\"method\":\"POST\"}");
        assertContains(out, "\"schema\":{\"$schema\":");
        assertContains(out, "\"unsupported\":[]}");
        //Must be parseable JSON
        Owned<IPropertyTree> parsed = createPTreeFromJSONString(out.str());
        CPPUNIT_ASSERT(parsed != nullptr);
    }
};

CPPUNIT_TEST_SUITE_REGISTRATION(RjsfSchemaTest);
CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(RjsfSchemaTest, "RjsfSchemaTest");

#endif
