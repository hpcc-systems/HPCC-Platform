/*##############################################################################

    HPCC SYSTEMS software Copyright (C) 2012 HPCC Systems®.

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

#pragma warning(disable : 4786)

#include "esphttp.hpp"

//Jlib
#include "jliball.hpp"

//SCM Interfaces
#include "esp.hpp"
//#include "IAEsp.hpp"

//ESP Core
#include "espthread.hpp"
#include "espbinding.hpp"

#include "bindutil.hpp"

#include "httpbinding.hpp"
#include "htmlpage.hpp"
#include  "seclib.hpp"
#include "../../../system/security/shared/secloader.hpp"
#include  "../../SOAP/Platform/soapmessage.hpp"
#include  "../../SOAP/Platform/soapbind.hpp"
#include "xmlvalidator.hpp"
#include "xsdparser.hpp"
#include "espsecurecontext.hpp"
#include "jsonhelpers.hpp"
#include "rjsfschema.hpp"
#include "dasds.hpp"
#include "daclient.hpp"
#include "workunit.hpp"
#include "cumulativetimer.hpp"
#include <memory>

#ifdef _USE_CPPUNIT
#include <cppunit/extensions/HelperMacros.h>
#include "basesecurity.hpp"
#endif

#include "esdl_def_helper.hpp"
#include "datamasking.h"


#define FILE_UPLOAD     "FileUploadAccess"
#define DEFAULT_HTTP_PORT 80

static HINSTANCE getXmlLib()
{
    const char* name = SharedObjectPrefix "xmllib" SharedObjectExtension;
    HINSTANCE xmllib = LoadSharedObject(name,true,false);
    if (!LoadSucceeded(xmllib))
        throw MakeStringException(-1,"load %s failed with code %d", name, GetSharedObjectError());
    return xmllib;
}

static IXslProcessor* getXmlLibXslProcessor()
{
    static Owned<IXslProcessor> processor;
    if (!processor)
    {
        typedef IXslProcessor* (*getXslProcessor_t)();
        getXslProcessor_t f = (getXslProcessor_t)GetSharedProcedure(getXmlLib(), "getXslProcessor");
        processor.setown(f());
    }
    return processor.get();
}

static IXmlValidator* getXmlLibXmlValidator()
{
    static Owned<IXmlValidator> v;
    if (!v)
    {
        typedef IXmlDomParser* (*getDomParser_t)();
        getDomParser_t f = (getDomParser_t)GetSharedProcedure(getXmlLib(), "getXmlDomParser");
        Owned<IXmlDomParser> d = f();
        v.setown(d->createXmlValidator());
    }
    return v.get();
}

static IXmlSchema* createXmlSchema(const char* schema)
{
    const char* name = SharedObjectPrefix "xmllib" SharedObjectExtension;
    HINSTANCE xmllib = LoadSharedObject(name,true,false);
    if (!LoadSucceeded(xmllib))
        throw MakeStringException(-1,"load %s failed with code %d", name, GetSharedObjectError());
    typedef IXmlSchema* (*XmlSchemaCreator)(const char*);
    XmlSchemaCreator creator = (XmlSchemaCreator)GetSharedProcedure(xmllib, "createXmlSchemaFromString");
    if (!creator)
        throw MakeStringException(-1,"load XmlSchema factory failed: createXmlSchemaFromString()");

    return creator(schema);
}

static void setBndCfgServiceType(IPropertyTree* tree, const char* procName, IPropertyTree* bndCfg)
{
    const char* srvName = bndCfg->queryProp("@service");
    if (isEmptyString(srvName))
        return;

    Owned<IPropertyTree> srvCfg = getServiceConfig(tree, srvName, procName);
    if (!srvCfg)
        return;

    const char* srvType = srvCfg->queryProp("@type");
    if (!isEmptyString(srvType))
        bndCfg->setProp("@serviceType", srvType);
}


static void generateEsdlNamespace(IEspContext &context, CHttpRequest* request, const char *serv, const char *method, StringBuffer &ns) {
    ns.append("urn:hpccsystems:ws:");
    if (serv && *serv)
        ns.appendLower(strlen(serv), serv);

    if (method && *method)
        ns.append(":").append(method);
    ns.toLowerCase();
}

class CEspCorsAllowedOrigin : public CInterfaceOf<IEspCorsAllowedOrigin>
{
    StringBuffer hostPort;
    StringBuffer allowedMethodsCSV;
    StringBuffer maxAge;

    StringArray methods;
    StringArray headers;

    bool httpsOnly = false;
    bool wildHostPort = false;
    bool hasWildHeader = false; //optimize the case where no wild headers are configured

    public:
        void appendMethods(const char *methodCSV)
        {
            if (isEmptyString(methodCSV))
                return;
            methods.appendListUniq(methodCSV, ",");
        }
        void appendHeaders(const char *headerCSV)
        {
            if (isEmptyString(headerCSV))
                return;
            headers.appendListUniq(headerCSV, ",");
            if (!hasWildHeader && isWildString(headerCSV))
                hasWildHeader = true;
        }
        CEspCorsAllowedOrigin(IPropertyTree *allowed, const char *_origin)
        {
            StringBuffer scheme;
            StringBuffer unused;
            StringBuffer port;
            splitUrlIsolateScheme(_origin, unused, unused, scheme, hostPort, port, unused);
            if (port.length())
                hostPort.append(':').append(port);

            //Allow-Max-Age of 7200 (2 hours) matches the limit in chrome
            const char *allowedMaxAge = allowed->queryProp("@maxAge");
            maxAge.set(isEmptyString(allowedMaxAge) ? "7200" : allowed->queryProp("@maxAge"));

            httpsOnly = strieq(scheme, "https://");
            wildHostPort = isWildString(hostPort);

            Owned<IPropertyTreeIterator> methodList = allowed->getElements("methods");
            if (methodList->first())
            {
                ForEach(*methodList)
                    appendMethods(methodList->get().queryProp("."));
            }
            else if (allowed->hasProp("@methods")) //configured as scalar rather than array
                appendMethods(allowed->queryProp("@methods"));
            else
                appendMethods(allowed->queryProp("GET, POST, OPTIONS"));

            //build allowedMethodsCSV to cache response header
            ForEachItemIn(i, methods)
            {
                if (allowedMethodsCSV.length())
                    allowedMethodsCSV.append(", ");
                allowedMethodsCSV.append(methods.item(i));
            }

            Owned<IPropertyTreeIterator> headerList = allowed->getElements("headers");
            if (headerList->first())
            {
                ForEach(*headerList)
                    appendHeaders(headerList->get().queryProp("."));
            }
            else if (allowed->hasProp("@headers")) //configured as scalar rather than array
                appendHeaders(allowed->queryProp("@headers"));
            else
            {
                headers.append("*");
                hasWildHeader = true;
            }
        }
        virtual bool match(const char *origin, const char *method) const override
        {
            //scheme should be either "https://"" or "http://""
            if (strnicmp(origin, "http", 4)!=0) //unknown scheme
                return false;
            bool isHttps = origin[4]=='s';
            if (!isHttps && httpsOnly)
                return false;
            origin += (isHttps) ? 5 : 4;
            if (strnicmp(origin, "://", 3)!=0) //unknown scheme
                return false;
            origin+=3;
            bool match = false;
            if (wildHostPort)
                match = WildMatch(origin, hostPort, true);
            else
                match = strieq(origin, hostPort);
            if (match && !isEmptyString(method))
                match = methods.contains(method);
            return match;
        }
        virtual const char *queryAllowedMethodsCSV() const override
        {
            return allowedMethodsCSV;
        }
        virtual bool isAllowedHeader(const char *header) const override
        {
            // HTTP header names are case-insensitive and browsers typically send them in lower case
            ForEachItemIn(i, headers)
            {
                if (strieq(header, headers.item(i)))
                    return true;
                if (hasWildHeader && WildMatch(header, headers.item(i), true))
                    return true;
            }
            return false;
        }
        virtual const char *getAllowedHeadersCSV(const char *requestedHeaders, StringBuffer &allowedHeadersCSV) const override
        {
            StringArray requested;
            requested.appendListUniq(requestedHeaders, ",");
            ForEachItemIn(i, requested)
            {
                const char *requestedHeader = requested.item(i);
                if (isAllowedHeader(requestedHeader))
                {
                    if (allowedHeadersCSV.length())
                        allowedHeadersCSV.append(", ");
                    allowedHeadersCSV.append(requestedHeader);
                }
            }
            return allowedMethodsCSV.str();
        }
        virtual const char *queryMaxAge() const override
        {
            return maxAge;
        }
};

class CEspCorsHelper : public CInterfaceOf<IEspCorsHelper>
{
    private:
        IArrayOf<IEspCorsAllowedOrigin> allowed;

    public:
        CEspCorsHelper(IPropertyTree *cors)
        {
            if (!cors)
                return;
            Owned<IPropertyTreeIterator> corsAllowed = cors->getElements("allowed");
            ForEach(*corsAllowed)
            {
                const char *origin = corsAllowed->query().queryProp("@origin");
                if (isEmptyString(origin))
                    continue;
                Owned<IEspCorsAllowedOrigin> allowedOrigin = new CEspCorsAllowedOrigin(&corsAllowed->query(), origin);
                allowed.append(*allowedOrigin.getClear());
            }
        }
        virtual const IEspCorsAllowedOrigin *find(const char *origin, const char *method) const override
        {
            ForEachItemIn(i, allowed)
            {
                if (allowed.item(i).match(origin, method))
                    return &allowed.item(i);
            }
            return nullptr;
        }

};

IEspCorsHelper *createEspCorsHelper(IPropertyTree *cors)
{
    return new CEspCorsHelper(cors);
}

static std::map<std::string, Owned<ISecManager>> ldapInstances;
static CriticalSection ldapInstancesCS{SYNC_LOCATION};


static void formatVersion(double version, StringBuffer& out)
{
    out.clear();
    out.appendf("%.2f", version);
}

EspHttpBinding::EspHttpBinding(IPropertyTree* tree, const char *bindname, const char *procname)
{
    Owned<IPropertyTree> proc_cfg = getProcessConfig(tree, procname);
    m_viewConfig = proc_cfg ? proc_cfg->getPropBool("@httpConfigAccess") : false;
    m_formOptions = proc_cfg ? proc_cfg->getPropBool("@formOptionsAccess") : false;
    m_includeSoapTest = true;
    m_includeJsonTest = true;
    m_configFile.set(tree ? tree->queryProp("@config") : "esp.xml");
    Owned<IPropertyTree> bnd_cfg = getBindingConfig(tree, bindname, procname);
    m_wsdlVer=0.0;
    processName.set(procname);

    // get the config default version
    const char* defVersion = bnd_cfg->queryProp("@defaultServiceVersion");
    if (defVersion && *defVersion)
        m_defaultSvcVersion.set(defVersion);

    if(!bnd_cfg)
    {
        m_filespath.append(getCFD()).append("files/");
    }
    else
    {
        if (!bnd_cfg->getProp("@baseFilesPath", m_filespath))
            m_filespath.append(getCFD()).append("./files/");

        m_host.set(bnd_cfg->queryProp("@netAddress"));
        m_port = bnd_cfg->getPropInt("@port");

        const char *realm = bnd_cfg->queryProp("@realm");
        if (realm)
            m_realm.set(realm);
        else
        {
            StringBuffer xpath;
            xpath.appendf("EspBinding[@port='%d']", m_port);
            Owned<IPropertyTreeIterator> bindings = proc_cfg->getElements(xpath.str());
            for (bindings->first(); bindings->isValid(); bindings->next())
            {
                const char *type = bindings->query().queryProp("@type");
                if (type && !stricmp(type, "ws_smcSoapBinding"))
                {
                    m_realm.set("EclWatch");
                    break;
                }
            }

            if (!m_realm.length())
            {
                const char *srvName = bnd_cfg->queryProp("@service");
                if (srvName)
                {
                    Owned<IPropertyTree> srv_cfg = getServiceConfig(tree, srvName, procname);
                    if (srv_cfg)
                    {
                        realm = srv_cfg->queryProp("@type");
                        const char *ssfile=srv_cfg->queryProp("@subservices");
                        if (ssfile && checkFileExists(ssfile))
                            m_subservices.setown(createPTreeFromXMLFile(ssfile, ipt_caseInsensitive));
                    }
                }

                m_realm.set((realm) ? realm : "EspServices");
            }
        }

        m_wsdlAddress.append(bnd_cfg->queryProp("@wsdlServiceAddress"));
        if (!m_wsdlAddress.length())
        {
            const char *host=getHost();
            if (!host || !(*host) || !strcmp(host, ".") || !strcmp(host, "0.0.0.0"))
                queryHostIP().getHostText(m_wsdlAddress);
            else
                m_wsdlAddress.append(host);
            if (!strchr(m_wsdlAddress.str(), ':') && m_port!=80 && m_port!=443)
                m_wsdlAddress.append(':').append(m_port);
        }
        if (strnicmp(m_wsdlAddress.str(), "http", 4))
            m_wsdlAddress.insert(0, (m_port!=443) ? "http://" : "https://");

        corsHelper.setown(createEspCorsHelper(bnd_cfg->queryPropTree("cors")));
        Owned<IPropertyTree> authcfg = bnd_cfg->getPropTree("Authenticate");
        if(authcfg != NULL)
        {
            //Instantiate a Security Manager
            m_authtype.set(authcfg->queryProp("@type"));
            m_authmethod.set(authcfg->queryProp("@method"));
            if (!m_authmethod.isEmpty())
            {
                Owned<IPropertyTree> secMgrCfg;
                if(proc_cfg.get() != NULL)
                {
                    VStringBuffer sb("SecurityManagers/SecurityManager[@name='%s']", m_authmethod.str());
                    Owned<IPropertyTree> smTree;
                    smTree.setown(proc_cfg->getPropTree(sb.str()));
                    if (smTree && smTree->hasProp("@type"))
                        secMgrCfg.setown(smTree->getPropTree(smTree->queryProp("@type")));
                }

                if (secMgrCfg)
                {
                    //This is a Pluggable Security Manager
                    setBndCfgServiceType(tree, procname, bnd_cfg);
                    m_secmgr.setown(SecLoader::loadPluggableSecManager<ISecManager>(bindname, bnd_cfg, secMgrCfg));
                    m_authmap.setown(m_secmgr->createAuthMap(authcfg));
                    m_feature_authmap.setown(m_secmgr->createFeatureMap(authcfg));
                    m_setting_authmap.setown(m_secmgr->createSettingMap(authcfg));
                }
                else
                {
                    //Legacy Security Manager
                    if(stricmp(m_authmethod.str(), "LdapSecurity") == 0)
                    {
                        StringBuffer lsname;
                        authcfg->getProp("@config", lsname);
                        Owned<IPropertyTree> lscfg = bnd_cfg->getPropTree(StringBuffer(".//ldapSecurity[@name=").appendf("\"%s\"]", lsname.str()).str());
                        if(lscfg == NULL)
                        {
                            if(proc_cfg.get() != NULL)
                                lscfg.setown(proc_cfg->getPropTree(StringBuffer("ldapSecurity[@name=").appendf("\"%s\"]", lsname.str()).str()));
                            if(lscfg == NULL)
                            {
                                OERRLOG("can't find bnd_cfg for LdapSecurity %s", lsname.str());
                                throw MakeStringException(-1, "can't find bnd_cfg for LdapSecurity %s", lsname.str());
                            }
                        }

                        StringBuffer resourcesBaseDnBuf;
                        authcfg->getProp("@resourcesBasedn", resourcesBaseDnBuf);

                        StringBuffer workunitsBaseDnBuff;
                        authcfg->getProp("@workunitsBasedn", workunitsBaseDnBuff);

                        std::string instanceParams;
                        instanceParams.append(resourcesBaseDnBuf.str()).append(":").append(workunitsBaseDnBuff.str());
                        toLower(instanceParams);

                        {
                            CriticalBlock block(ldapInstancesCS);

                            auto it = ldapInstances.find(instanceParams);
                            if (it != ldapInstances.end())
                            {
                                m_secmgr.set(it->second);
                            }
                            else
                            {
                                auto pSecMgr = SecLoader::loadSecManager("LdapSecurity", "EspHttpBinding", LINK(lscfg));
                                if (!pSecMgr)
                                    throw MakeStringException(-1, "error generating SecManager");
                                ldapInstances.emplace(instanceParams, pSecMgr);
                                m_secmgr.set(pSecMgr);
                            }
                        }

                        StringBuffer basednbuf;
                        authcfg->getProp("@resourcesBasedn", basednbuf);
                        m_secmgr->setExtraParam("resourcesBasedn", basednbuf.str());
                        basednbuf.clear();
                        authcfg->getProp("@workunitsBasedn", basednbuf);
                        m_secmgr->setExtraParam("workunitsBasedn", basednbuf.str());

                        m_authmap.setown(m_secmgr->createAuthMap(authcfg));
                        m_feature_authmap.setown(m_secmgr->createFeatureMap(authcfg));
                        m_setting_authmap.setown(m_secmgr->createSettingMap(authcfg));
                    }
                    else if(strieq(m_authmethod.str(), "Local") || strieq(m_authmethod.str(), "Default"))
                        throw makeStringExceptionV(-1, "obsolete auth method %s; update configuration", m_authmethod.str());

                    IRestartManager* restartManager = dynamic_cast<IRestartManager*>(m_secmgr.get());
                    if(restartManager!=NULL)
                    {
                        IRestartHandler* pHandler = dynamic_cast<IRestartHandler*>(getESPContainer());
                        if(pHandler!=NULL)
                            restartManager->setRestartHandler(pHandler);
                    }
                }
            }
        }
    }

    if(m_secmgr.get())
    {
        const char* desc = m_secmgr->getDescription();
        if(desc && *desc)
            m_challenge_realm.appendf("ESP (Authentication: %s)", desc);
    }
    if(m_challenge_realm.length() == 0)
        m_challenge_realm.append("ESP");

    setUnrestrictedSSTypes();

    const char* authDomain = bnd_cfg->queryProp("@authDomain");
    if (!isEmptyString(authDomain))
        domainName.set(authDomain);
    else
        domainName.set("default");

    //Even for non-session based environment, the sessionIDCookieName may be used to
    //remove session related cookies cached in some browser page.
    sessionIDCookieName.setf("%s%d", SESSION_ID_COOKIE, m_port);
    if (!m_secmgr.get() || !daliClientActive())
    {
        VStringBuffer xpath("AuthDomains/AuthDomain[@domainName=\"%s\"]", domainName.get());
        IPropertyTree* authDomainTree = proc_cfg->queryPropTree(xpath);
        if (!daliClientActive() && authDomainTree)
        {
            const char* authType = authDomainTree->queryProp("@authType");
            // Missing authType is assumed to be AuthTypeMixed - see readAuthDomainCfg()
            if (isEmptyString(authType) || !strieq(authType, "AuthPerRequestOnly"))
                throw MakeStringException(-1, "ESP binding %s cannot use AuthDomain named '%s'. Since no dali is active only AuthPerRequestOnly domains are allowed.", bindname, domainName.str());
        }

        domainAuthType = AuthPerRequestOnly;
        Owned<IPropertyTree> authcfg = proc_cfg->getPropTree("Authentication");
        if (authcfg)
        {
            const char* authmethod = authcfg->queryProp("@method");
            if (authmethod && strieq(authmethod, "userNameOnly"))
            {
                //The @getUserNameUnrestrictedResources contains URLs which may be used by the getUserNameURL page.
                //For example, an icon file on the getUserNameURL page.
                const char* unrestrictedResources = authcfg->queryProp("@getUserNameUnrestrictedResources");
                if (!isEmptyString(unrestrictedResources))
                    readUnrestrictedResources(unrestrictedResources);
                else
                    readUnrestrictedResources(DEFAULT_UNRESTRICTED_RESOURCES);

                const char* getUserNameURL = authcfg->queryProp("@getUserNameURL");
                if (!isEmptyString(getUserNameURL))
                    loginURL.set(getUserNameURL);
                else
                    loginURL.set(DEFAULT_GET_USER_NAME_URL);
                const char* _loginLogoURL = authcfg->queryProp("@loginLogoURL");
                if (!isEmptyString(_loginLogoURL))
                    loginLogoURL.set(_loginLogoURL);
                else
                    loginLogoURL.set(DEFAULT_LOGIN_LOGO_URL);
                domainAuthType = AuthUserNameOnly;
            }
        }
        return;
    }

    readAuthDomainCfg(proc_cfg);

    if ((domainAuthType == AuthPerSessionOnly) || (domainAuthType == AuthTypeMixed))
    {
        espSessionSDSPath.setf("%s/%s[@name=\"%s\"]", PathSessionRoot, PathSessionProcess, processName.get());
        sessionSDSPath.setf("%s/%s[@port=\"%d\"]/", espSessionSDSPath.str(), PathSessionApplication, m_port);
        checkSessionTimeoutSeconds = proc_cfg->getPropInt("@checkSessionTimeoutSeconds", ESP_CHECK_SESSION_TIMEOUT);
    }

    setABoolHash(proc_cfg->queryProp("@urlAlias"), serverAlias);
}

static int compareLength(char const * const *l, char const * const *r) { return strlen(*l) - strlen(*r); }

void EspHttpBinding::readAuthDomainCfg(IPropertyTree* procCfg)
{
    VStringBuffer xpath("AuthDomains/AuthDomain[@domainName=\"%s\"]", domainName.get());
    IPropertyTree* authDomainTree = procCfg->queryPropTree(xpath);
    if (authDomainTree)
    {
        const char* authType = authDomainTree->queryProp("@authType");
        if (isEmptyString(authType) || strieq(authType, "AuthTypeMixed"))
            domainAuthType = AuthTypeMixed;
        else if (strieq(authType, "AuthPerSessionOnly"))
            domainAuthType = AuthPerSessionOnly;
        else
        {
            domainAuthType = AuthPerRequestOnly;
            return;
        }

        int clientSessionTimeoutMinutes = authDomainTree->getPropInt("@clientSessionTimeoutMinutes", ESP_SESSION_TIMEOUT);
        if (clientSessionTimeoutMinutes < 0)
            clientSessionTimeoutSeconds = ESP_SESSION_NEVER_TIMEOUT;
        else
            clientSessionTimeoutSeconds = clientSessionTimeoutMinutes * 60;

        //The serverSessionTimeoutMinutes is used to clean the sessions by ESP server after the sessions have been timed out on ESP clients.
        //Considering possible network delay, serverSessionTimeoutMinutes should be greater than clientSessionTimeoutMinutes.
        int serverSessionTimeoutMinutes = authDomainTree->getPropInt("@serverSessionTimeoutMinutes", 0);
        if ((serverSessionTimeoutMinutes < 0) || (clientSessionTimeoutMinutes < 0))
            serverSessionTimeoutSeconds = ESP_SESSION_NEVER_TIMEOUT;
        else
            serverSessionTimeoutSeconds = serverSessionTimeoutMinutes * 60;
        if (serverSessionTimeoutSeconds < clientSessionTimeoutSeconds)
            serverSessionTimeoutSeconds = 2 * clientSessionTimeoutSeconds;

        //The @unrestrictedResources contains URLs which may be used before a user is authenticated.
        //For example, an icon file on the login page.
        const char* unrestrictedResources = authDomainTree->queryProp("@unrestrictedResources");
        if (!isEmptyString(unrestrictedResources))
            readUnrestrictedResources(unrestrictedResources);

        const char* _loginURL = authDomainTree->queryProp("@logonURL");
        if (!isEmptyString(_loginURL))
            loginURL.set(_loginURL);
        else
            loginURL.set(DEFAULT_LOGIN_URL);
        const char* _loginLogoURL = authDomainTree->queryProp("@loginLogoURL");
        if (!isEmptyString(_loginLogoURL))
            loginLogoURL.set(_loginLogoURL);
        else
            loginLogoURL.set(DEFAULT_LOGIN_LOGO_URL);

        const char* _logoutURL = authDomainTree->queryProp("@logoutURL");
        if (!isEmptyString(_logoutURL))
        {
            logoutURL.set(_logoutURL);
            domainAuthResources.setValue(logoutURL.get(), true);
        }

        //Read pre-configured 'invalidURLsAfterAuth'. Separate the comma separated string to a
        //list. Store them into BoolHash for quick lookup.
        setABoolHash(authDomainTree->queryProp("@invalidURLsAfterAuth"), invalidURLsAfterAuth);
    }
    else
    {//old environment.xml
        domainAuthType = AuthTypeMixed;
        readUnrestrictedResources(DEFAULT_UNRESTRICTED_RESOURCES);
        loginURL.set(DEFAULT_LOGIN_URL);
    }

    if (!loginURL.isEmpty())
        setABoolHash(loginURL.get(), invalidURLsAfterAuth);
    setABoolHash("/esp/login", invalidURLsAfterAuth);
    domainAuthResourcesWildMatch.sortCompare(compareLength);
}

void EspHttpBinding::readUnrestrictedResources(const char* resources)
{
    StringArray resourceArray;
    resourceArray.appendListUniq(resources, ",");
    ForEachItemIn(i, resourceArray)
    {
        const char* resource = resourceArray.item(i);
        if (isEmptyString(resource))
            continue;
        if (isWildString(resource))
            domainAuthResourcesWildMatch.append(resource);
        else
            domainAuthResources.setValue(resource, true);
    }
}

//Set the subservice types (wsdl, xsd, etc) which do not need user authentication.
void EspHttpBinding::setUnrestrictedSSTypes()
{
    unrestrictedSSTypes.insert(sub_serv_wsdl);
    unrestrictedSSTypes.insert(sub_serv_xsd);
    unrestrictedSSTypes.insert(sub_serv_reqsamplexml);
    unrestrictedSSTypes.insert(sub_serv_respsamplexml);
    unrestrictedSSTypes.insert(sub_serv_reqsamplejson);
    unrestrictedSSTypes.insert(sub_serv_respsamplejson);
}

bool EspHttpBinding::isUnrestrictedSSType(sub_service ss) const
{
    auto search = unrestrictedSSTypes.find(ss);
    return (search != unrestrictedSSTypes.end());
}

//Check whether the url is valid or not for redirect after authentication.
bool EspHttpBinding::canRedirectAfterAuth(const char* url) const
{
    if (isEmptyString(url))
        return false;

    bool* found = invalidURLsAfterAuth.getValue(url);
    return (!found || !*found);
}

//Use the origin header to check whether the request is a CORS request or not.
bool EspHttpBinding::isCORSRequest(const char* originHeader)
{
    if (isEmptyString(originHeader))
        return false;

    const char* ptr = nullptr;
    if (strnicmp(originHeader, "http://", 7) == 0)
        ptr = originHeader + 7;
    else if (strnicmp(originHeader, "https://", 8) == 0)
        ptr = originHeader + 8;
    else
        return true;

    StringBuffer ipStr; //ip or network alias
    while(*ptr && *ptr != ':')
    {
        ipStr.append(*ptr);
        ptr++;
    }

    IpAddress ip(ipStr.str());
    if (ip.ipequals(queryHostIP()))
        return false;

    int port = 0;
    if (*ptr && *ptr == ':')
    {
        ptr++;
        while(*ptr && isdigit(*ptr))
        {
            port = 10*port + (*ptr-'0');
            ptr++;
        }
    }
    if (port == 0)
        port = DEFAULT_HTTP_PORT;

    if (port != getPort())
        return true;


    bool* found = serverAlias.getValue(ipStr.str());
    return (!found || !*found);
}

void EspHttpBinding::setABoolHash(const char* csv, BoolHash& hash) const
{
    if (isEmptyString(csv))
        return;

    StringArray aList;
    aList.appendListUniq(csv, ",");
    ForEachItemIn(i, aList)
    {
        const char* s = aList.item(i);
        bool* found = hash.getValue(s);
        if (!found || !*found)
            hash.setValue(s, true);
    }
}

StringBuffer &EspHttpBinding::generateNamespace(IEspContext &context, CHttpRequest* request, const char *serv, const char *method, StringBuffer &ns)
{
    ns.append("urn:hpccsystems:ws:");
    if (serv && *serv)
        ns.appendLower(strlen(serv), serv);
    return ns;
}

void EspHttpBinding::getSchemaLocation( IEspContext &context, CHttpRequest* request, StringBuffer &ns, StringBuffer &schemaLocation )
{
    // Standards specify that schemaLocation is a list of pairs of URIs, where the
    // the first of each pair is the namespace and the second is a hint where to
    // find the schema associated with that namespace. Limited exceptions to that
    // don't apply here.
    //
    // See https://www.w3.org/TR/xmlschema-1/#composition-instances

    const char* svcName = request->queryServiceName();
    const char* method = request->queryServiceMethod();
    if ( !svcName || !(*svcName) )
        return;

    const char* wsdlAddr = request->queryParameters()->queryProp("__wsdl_address");

    if (isEmptyString(wsdlAddr) || !(ns.length()) )
        return;

    schemaLocation.appendf("%s %s/%s/%s?xsd&ver_=%g", ns.str(), wsdlAddr, svcName, method ? method : "", context.getClientVersion());
}

int EspHttpBinding::getMethodDescription(IEspContext &context, const char *serv, const char *method, StringBuffer &page)
{
    StringBuffer key(method);
    StringAttr *descrStr=desc_map.getValue(key.toUpperCase().str());
    page.append(descrStr ? descrStr->get() : "No description available");
    return 0;
}

int EspHttpBinding::getMethodHelp(IEspContext &context, const char *serv, const char *method, StringBuffer &page)
{
    StringBuffer key(method);
    StringAttr *helpStr=help_map.getValue(key.toUpperCase().str());
    page.append(helpStr ? helpStr->get() : "No Help available");
    return 0;
}

bool EspHttpBinding::isMethodInService(IEspContext& context, const char *servname, const char *methname)
{
    StringBuffer serviceQName;
    StringBuffer methodQName;
    if (!qualifyServiceName(context, servname, methname, serviceQName, &methodQName))
        return false;

    if (methodQName.length() > 0)
        return true;

    return isMethodInSubService(context, servname, methname);
}

bool EspHttpBinding::qualifySubServiceName(IEspContext &context, const char *servname, const char *methname, StringBuffer &servQName, StringBuffer *methQName)
{
    if (m_subservices)
    {
        StringBuffer xpath;
        xpath.appendf("SubService[@name='%s']/@name", servname);
        const char *qname=m_subservices->queryProp(xpath.str());
        if (qname)
        {
            servQName.clear().append(qname);
            return qualifyMethodName(context, methname, methQName);
        }
    }
    return false;
}

bool EspHttpBinding::hasSubService(IEspContext &context, const char *name)
{
    if (m_subservices)
    {
        StringBuffer xpath;
        xpath.appendf("SubService[@name='%s']", name);
        return m_subservices->hasProp(xpath.str());
    }
    return false;
}

bool EspHttpBinding::rootAuthRequired()
{
    if(!m_authmap.get())
        return false;

    if(!stricmp(m_authmethod.str(), "UserDefined") && m_authmap->shouldAuth("/"))
        return true;

    Owned<ISecResourceList> rlist = m_authmap->getResourceList("/");
    if (rlist.get() == NULL)
        return false;

    return true;
}


bool EspHttpBinding::authRequired(CHttpRequest *request)
{
    StringBuffer path;
    request->getPath(path);
    if(path.length() == 0)
    {
        throw MakeStringException(-1, "Path is empty for http request");
    }
    if(m_authmap.get() == NULL)
        return false;

    if(stricmp(m_authmethod.str(), "UserDefined") == 0 && m_authmap->shouldAuth(path.str()))
        return true;

    ISecResourceList* rlist = m_authmap->getResourceList(path.str());
    if(rlist == NULL)
        return false;
    request->queryContext()->setResources(rlist);

    return true;
}

void EspHttpBinding::populateSecurityContext(IEspContext &context)
{
    context.setSecManger(m_secmgr.getLink());
    context.setFeatureAuthMap(m_feature_authmap.getLink());
}

void EspHttpBinding::populateSecuritySettings(IEspContext &context)
{
    if (m_setting_authmap.get() != nullptr)
    {
        ISecResourceList *settingList = m_setting_authmap->getResourceList("*");
        if (settingList == nullptr)
            return;
        if (getEspLogLevel() >= LogMax)
        {
            StringBuffer settings;
            DBGLOG("Set security settings: %s", settingList->toString(settings).str());
        }
        context.setSecuritySettings(settingList);
    }
}

void EspHttpBinding::populateRequest(CHttpRequest *request)
{
    IEspContext* ctx = request->queryContext();
    populateSecurityContext(*ctx);

    StringBuffer userid, password, realm, peer;
    ctx->getUserID(userid);

    if(m_secmgr.get() == NULL)
    {
        return;
    }


    ISecUser *user = m_secmgr->createUser(userid.str(), ctx->querySecureContext());
    if(user == NULL)
    {
        UWARNLOG("Couldn't create ISecUser object for %s", userid.str());
        return;
    }

    ctx->getPassword(password);
    user->credentials().setPassword(password.str());

    ctx->getRealm(realm);
    user->setRealm(realm.str());

    ctx->getPeer(peer);
    user->setPeer(peer.str());

    ctx->setUser(user);
    populateSecuritySettings(*ctx);
    return ;
}

bool EspHttpBinding::doAuth(IEspContext* ctx)
{
    if(m_authtype.length() == 0 || stricmp(m_authtype.str(), "Basic") == 0)
    {
        static const char* timerName = "custom_fields.basicAuthTime";
        CumulativeTimer* timer = ctx->queryTraceSummaryCumulativeTimer(LogNormal, timerName, TXSUMMARY_GRP_ENTERPRISE);
        std::unique_ptr<CumulativeTimer::Scope> authScope;
        if (timer)
            authScope.reset(new CumulativeTimer::Scope(timer));
        else
            IWARNLOG("'%s' is an invalid cumulative timer name; check for duplicate use", timerName);

        ctx->addTraceSummaryTimeStamp(LogMin, "custom_fields.authStart", TXSUMMARY_GRP_ENTERPRISE);
        bool result = basicAuth(ctx);
        ctx->addTraceSummaryTimeStamp(LogMin, "custom_fields.authEnd", TXSUMMARY_GRP_ENTERPRISE);
        return result;
    }

    return false;
}

bool EspHttpBinding::basicAuth(IEspContext* ctx)
{
    StringBuffer userid;
    ctx->getUserID(userid);
    if(userid.length() == 0)
    {
        ctx->setAuthError(EspAuthErrorEmptyUserID);
        ctx->AuditMessage(AUDIT_TYPE_ACCESS_FAILURE, "Authentication", "Access Denied: No username provided");
        return false;
    }

    if(stricmp(m_authmethod.str(), "UserDefined") == 0)
        return true;

    ISecUser *user = ctx->queryUser();
    if(user == NULL)
    {
        UWARNLOG("Can't find user in context");
        ctx->setAuthError(EspAuthErrorUserNotFoundInContext);
        ctx->AuditMessage(AUDIT_TYPE_ACCESS_FAILURE, "Authentication", "Access Denied: No username provided");
        return false;
    }

    //Check if the password is a "real" password, or a workunit distributed access token
    const char * pwd = user->credentials().getPassword();
    if (isWorkunitDAToken(pwd))
    {
        wuTokenStates state = verifyWorkunitDAToken(user->getName(), pwd);//throws if cannot open workunit
        if (state == wuTokenValid)
        {
            user->setAuthenticateStatus(AS_AUTHENTICATED);
        }
        else
        {
            user->setAuthenticateStatus(AS_INVALID_CREDENTIALS);
            const char * reason = state == wuTokenInvalid ? "WUToken Workunit Token invalid" : "WUToken Workunit Inactive";
            ctx->AuditMessage(AUDIT_TYPE_ACCESS_FAILURE, "Authentication", reason);
            ctx->setAuthError(EspAuthErrorNotAuthenticated);
            ctx->setRespMsg(reason);
            user->credentials().setPassword(nullptr);
            return false;
        }
    }

    if(m_secmgr.get() == NULL)
    {
        UWARNLOG("No mechanism established for authentication");
        ctx->setAuthError(EspAuthErrorNoAuthMechanism);
        return false;
    }

    ISecResourceList* rlist = ctx->queryResources();
    if(rlist == NULL)
    {
        UWARNLOG("No Security Resource");
        ctx->setAuthError(EspAuthErrorEmptySecResource);
        return false;
    }

    bool authenticated = m_secmgr->authorize(*user, rlist, ctx->querySecureContext());
    if(!authenticated)
    {
        VStringBuffer err("User %s : ", user->getName());
        switch (user->getAuthenticateStatus())
        {
        case AS_PASSWORD_EXPIRED :
        case AS_PASSWORD_VALID_BUT_EXPIRED :
            err.append("Password expired");
            break;
        case AS_ACCOUNT_DISABLED :
            err.append("Account disabled");
            break;
        case AS_ACCOUNT_EXPIRED :
            err.append("Account expired");
            break;
        case AS_ACCOUNT_LOCKED :
            err.append("Account locked");
            break;
        case AS_INVALID_CREDENTIALS :
        default:
            err.append("Access Denied: User or password invalid");
        }
        ctx->AuditMessage(AUDIT_TYPE_ACCESS_FAILURE, "Authentication", err.str());
        ctx->setAuthError(EspAuthErrorNotAuthenticated);
        ctx->setRespMsg(err.str());
        return false;
    }
    bool authorized = true;
    for(unsigned i = 0; i < rlist->count(); i++)
    {
        ISecResource* curres = rlist->queryResource(i);
        if(curres != NULL)
        {
            int access = (int)curres->getAccessFlags();
            int required = (int)curres->getRequiredAccessFlags();
            if(access < required)
            {
                const char *desc=curres->getDescription();
                VStringBuffer msg("Access for user '%s' denied to: %s. Access=%d, Required=%d", user->getName(), desc?desc:"<no-desc>", access, required);
                ESPLOG(LogMin, "%s", msg.str());
                ctx->AuditMessage(AUDIT_TYPE_ACCESS_FAILURE, "Authorization", "Access Denied: Not Authorized", "Resource: %s [%s]", curres->getName(), (desc) ? desc : "");
                user->setAuthenticateStatus(AS_ACCOUNT_ROOT_ACCESS_DENIED);
                ctx->setRespMsg(msg.str());
                authorized = false;
                break;
            }
        }
    }

    if(authorized==false)
        return false;

    ISecPropertyList* securitySettings = ctx->querySecuritySettings();
    if(securitySettings == NULL)
        return authorized;

    m_secmgr->updateSettings(*user,securitySettings, ctx->querySecureContext());

    ctx->addTraceSummaryTimeStamp(LogMin, "basicAuth", TXSUMMARY_GRP_CORE);
    return authorized;
}

bool EspHttpBinding::queryCacheSeconds(const char *method, unsigned& cacheSeconds)
{
    StringBuffer key(method);
    unsigned* value = cacheSecondsMap.getValue(key.toUpperCase().str());
    if (!value)
        return false;
    cacheSeconds = *value;
    return true;
}

bool EspHttpBinding::queryCacheGlobal(const char *method)
{
    StringBuffer key(method);
    bool* cacheGlobal = cacheGlobalMap.getValue(key.toUpperCase().str());
    return cacheGlobal && *cacheGlobal;
}

const char* EspHttpBinding::createESPCacheID(CHttpRequest* request, StringBuffer& cacheID)
{
    StringBuffer idStr, msgType;
    if(request->isSoapMessage())
        msgType.set("SOAP");
    else if(request->isFormSubmission())
        msgType.set("FORM");

    if (!queryCacheGlobal(request->queryServiceMethod()))
    {
        const char* userID = request->queryContext()->queryUserId();
        if (!isEmptyString(userID))
            idStr.append(userID).append("_");
    }
    if (!msgType.isEmpty())
        idStr.append(msgType.str()).append("_");
    idStr.appendf("%s_%s_%s", request->queryServiceName(), request->queryServiceMethod(), request->queryAllParameterString());
    cacheID.append(hashc((unsigned char *)idStr.str(), idStr.length(), 0));
    return cacheID.str();
}

bool EspHttpBinding::sendFromESPCache(IEspCache* cacheClient, CHttpRequest* request, CHttpResponse* response, const char* cacheID)
{
    StringBuffer content, contentType;
    if (!cacheClient->readResponseCache(cacheID, content.clear(), contentType.clear()))
        ESPLOG(LogMax, "Failed to read from ESP Cache for %s.", request->queryServiceMethod());
    if (content.isEmpty() || contentType.isEmpty())
        return false;

    ESPLOG(LogMax, "Sending from ESP Cache for %s.", request->queryServiceMethod());
    response->setContentType(contentType.str());
    response->setContent(content.str());
    response->send();
    return true;
}

void EspHttpBinding::addToESPCache(IEspCache* cacheClient, CHttpRequest* request, CHttpResponse* response, const char* cacheID, unsigned cacheSeconds)
{
    StringBuffer content, contentType;
    response->getContent(content);
    response->getContentType(contentType);
    if (cacheClient->cacheResponse(cacheID, cacheSeconds, content.str(), contentType.str()))
        ESPLOG(LogMax, "AddTo ESP Cache for %s.", request->queryServiceMethod());
    else
        ESPLOG(LogMax, "Failed to add ESP Cache for %s.", request->queryServiceMethod());
}

void EspHttpBinding::clearCacheByGroupID(const char *ids)
{
    if (isEmptyString(ids))
        return;

    IEspContainer *espContainer = getESPContainer();
    if (!espContainer->hasCacheClient())
        return;

    ESPLOG(LogMax, "clearCacheByGroupID %s.", ids);
    StringArray errorMsgs;
    espContainer->clearCacheByGroupID(ids, errorMsgs);
    if (errorMsgs.length() > 0)
    {
        ForEachItemIn(i, errorMsgs)
            DBGLOG("%s", errorMsgs.item(i));
    }
}

void EspHttpBinding::handleHttpPost(CHttpRequest *request, CHttpResponse *response)
{
    StringBuffer cacheID;
    unsigned cacheSeconds = 0;
    IEspCache *cacheClient = nullptr;
    IEspContext &context = *request->queryContext();

    IEspContainer *espContainer = getESPContainer();
    if (espContainer->hasCacheClient() && (cacheMethods > 0)
        && queryCacheSeconds(request->queryServiceMethod(), cacheSeconds)) //ESP cache is needed for this method
    {
        cacheClient = (IEspCache*) espContainer->queryCacheClient(getCacheGroupID(request->queryServiceMethod()));
        if (cacheClient)
            createESPCacheID(request, cacheID);
        if (!cacheID.isEmpty() && !context.queryRequestParameters()->queryProp("dirty_cache")
            && sendFromESPCache(cacheClient, request, response, cacheID.str()))
            return;
    }

    if (request->isSoapMessage() || request->isJsonMessage())
    {
        request->queryParameters()->setProp("__wsdl_address", m_wsdlAddress.str());
        if(request->isJsonMessage())
            context.setResponseFormat(ESPSerializationJSON);
        onSoapRequest(request, response);
    }
    else if(request->isFormSubmission())
        onPostForm(request, response);
    else
        onPost(request, response);

    if (!cacheID.isEmpty())
        addToESPCache(cacheClient, request, response, cacheID.str(), cacheSeconds);
}

int EspHttpBinding::onGetUnrestricted(CHttpRequest* request, CHttpResponse* response,
    const char *serviceName, const char *methodName, sub_service sstype)
{
    IEspContext& context = *request->queryContext();
    LogLevel level = getEspLogLevel(&context);
    if (level >= LogNormal)
        DBGLOG("EspHttpBinding::onGetUnrestricted");

    response->setVersion(HTTP_VERSION);
    response->addHeader("Expires", "0");
    response->setStatus(HTTP_STATUS_OK);

    // adjust version if necessary
    if (m_defaultSvcVersion.get() && !context.queryRequestParameters()->queryProp("ver_"))
        context.setClientVersion(atof(m_defaultSvcVersion));

    switch (sstype)
    {
        case sub_serv_xsd:
            return onGetXsd(context, request, response, serviceName, methodName);
        case sub_serv_wsdl:
            return onGetWsdl(context, request, response, serviceName, methodName);
        case sub_serv_reqsamplexml:
            return onGetReqSampleXml(context, request, response, serviceName, methodName);
        case sub_serv_respsamplexml:
            return onGetRespSampleXml(context, request, response, serviceName, methodName);
        case sub_serv_respsamplejson:
            return onGetRespSampleJson(context, request, response, serviceName, methodName);
        case sub_serv_reqsamplejson:
            return onGetReqSampleJson(context, request, response, serviceName, methodName);
    }
    return 0;
}

static bool isRjsfPageAvailable(const char *filesPath);

int EspHttpBinding::onGet(CHttpRequest* request, CHttpResponse* response)
{
    IEspContext& context = *request->queryContext();

    // At this time, the request is already received and fully passed, and
    // the user authenticated
    LogLevel level = getEspLogLevel(&context);
    if (level >= LogNormal)
        DBGLOG("EspHttpBinding::onGet");

    response->setVersion(HTTP_VERSION);
    response->addHeader("Expires", "0");

    response->setStatus(HTTP_STATUS_OK);

    sub_service sstype = sub_serv_unknown;

    StringBuffer pathEx;
    StringBuffer serviceName;
    StringBuffer methodName;
    StringBuffer paramStr;

    request->getEspPathInfo(sstype, &pathEx, &serviceName, &methodName, false);

    // adjust version if necessary
    if (m_defaultSvcVersion.get() && !context.queryRequestParameters()->queryProp("ver_"))
    {
        switch(sstype)
        {
        case sub_serv_root:
        case sub_serv_main:
        case sub_serv_index:
        case sub_serv_xform:
        case sub_serv_soap_builder:
        case sub_serv_rjsf:
            context.setClientVersion(atof(m_defaultSvcVersion));

        default:
            break;
        }
    }

    switch (sstype)
    {
        case sub_serv_root:
        case sub_serv_main:
            return onGetRoot(context, request, response);
        case sub_serv_config:
            return onGetConfig(context, request, response);
        case sub_serv_getversion:
            return onGetVersion(context, request, response, serviceName.str());
        case sub_serv_index:
            return onGetIndex(context, request, response, serviceName.str());
        case sub_serv_files:
            checkInitEclIdeResponse(request, response);
            return onGetFile(context, request, response, pathEx.str());
        case sub_serv_itext:
            return onGetItext(context, request, response, pathEx.str());
        case sub_serv_iframe:
            return onGetIframe(context, request, response, pathEx.str());
        case sub_serv_content:
            return onGetContent(context, request, response, serviceName.str(), methodName.str());
        case sub_serv_method:
            return onGetService(context, request, response, serviceName.str(), methodName.str(), pathEx.str());
        case sub_serv_form:
            return onGetForm(context, request, response, serviceName.str(), methodName.str());
        case sub_serv_xform:
            return onGetXForm(context, request, response, serviceName.str(), methodName.str());
        case sub_serv_rjsf:
            return onGetRjsf(context, request, response, serviceName.str(), methodName.str());
        case sub_serv_result:
            return onGetResult(context, request, response, serviceName.str(), methodName.str(), pathEx.str());
        case sub_serv_instant_query:
            return onGetInstantQuery(context, request, response, serviceName.str(), methodName.str());
        case sub_serv_soap_builder:
            return onGetSoapBuilder(context, request, response, serviceName.str(), methodName.str());
        case sub_serv_json_builder:
            return onGetJsonBuilder(context, request, response, serviceName.str(), methodName.str());
        case sub_serv_query:
            return onGetQuery(context, request, response, serviceName.str(), methodName.str());
        case sub_serv_file_upload:
            return onStartUpload(context, request, response, serviceName.str(), methodName.str());
        default:
            return onGetNotFound(context, request,  response, serviceName.str());
    }

    return 0;
}

int EspHttpBinding::onGetStaticIndex(IEspContext &context, CHttpRequest* request,  CHttpResponse* response, const char *serv)
{
    return onGetNotFound(context, request,  response, serv);
}



//============================================================
// Filter out XML by schema using Schema parser without indent

static void setStartTag(IPTree* in, IXmlType* type, const char* tag,StringBuffer& out)
{
    int nAttrs = type->getAttrCount();
    out.appendf("<%s", tag);
    for (int attr=0; attr<nAttrs; attr++)
    {
        IXmlAttribute* att = type->queryAttr(attr);
        VStringBuffer prop("@%s", att->queryName());
        const char* val = in->queryProp(prop);
        if (val && *val)
        {
            StringBuffer encoded;
            encodeXML(val, encoded);
            out.appendf(" %s=\"%s\"", att->queryName(), encoded.str());
        }
    }
    out.append('>');
}

static void filterXmlBySchema(IPTree* in, IXmlType* type, const char* tag, StringBuffer& out)
{
    assertex(type);

    if (type->isComplexType())
    {
        const char *typeName = type->queryName();
        setStartTag(in,type,tag,out);

        int flds = type->getFieldCount();
        for (int i=0; i<flds; i++)
        {
            const char* fldName = type->queryFieldName(i);
            IPTree* fld = in ? in->queryBranch(fldName) : NULL;
            IXmlType* fldType = type->queryFieldType(i);

            //For fields that aren't self referencing, if there is no child data in the xml continue to put empty tags / defaults in place
            //  but if the field is self referencing, process recursively while there is data (fld), but stop when there is not (!fld).
            if (!fld && fldType && typeName)
            {
                const char *fldTypeName = fldType->queryName();
                if (fldTypeName)
                {
                    if (strncmp("ArrayOf", fldTypeName, 7)==0)
                        fldTypeName+=7;
                    if (streq(typeName, fldTypeName))
                        continue;
                }
            }
            filterXmlBySchema(fld,fldType,fldName,out);
        }
        if (flds==0)
        {
            if (type->getSubType() == SubType_Complex_SimpleContent) // the first field is baseType
            {
                const char* val = in->queryProp(".");
                if (val && *val) {
                    StringBuffer encoded;
                    encodeXML(val, encoded);
                    out.append(encoded);
                }
            }
        }
        out.appendf("</%s>",tag);
    }
    else if (type->isArray())
    {
        setStartTag(in,type,tag,out);
        //check xml first to decide items, if 0, check schema, generate 1 item by default
        const char* itemName = type->queryFieldName(0);
        IXmlType*   itemType = type->queryFieldType(0);
        if (!itemName || !itemType)
        {
            VStringBuffer s("*** Invalid array definition: tag=%s, itemName=%s", tag, itemName?itemName:"NULL");
            out.append(s);
            IERRLOG("%s", s.str());
            return;
        }

        bool hasChild = false;
        if (in)
        {
            Owned<IPTreeIterator> it = in->getElements(itemName);
            for (it->first(); it->isValid(); it->next())
            {
                hasChild = true;
                filterXmlBySchema(&it->query(), itemType, itemName, out);
            }
        }

        if (!hasChild)
        {
            filterXmlBySchema(NULL, itemType, itemName, out);
        }
        out.appendf("</%s>",tag);
    }
    else // simple type
    {
        setStartTag(in,type,tag,out);
        if (in)
        {
            const char* value = in->queryProp(NULL);
            if (value)
                encodeUtf8XML(value,out);
        }
        out.appendf("</%s>", tag);
    }
}

static void filterXmlBySchema(StringBuffer& in, StringBuffer& schema, const char* name, StringBuffer& out)
{
    Owned<IXmlSchema> sp = createXmlSchema(schema);
    Owned<IPTree> tree = createPTreeFromXMLString(in);

    //VStringBuffer name("tns:%s", tree->queryName());
    IXmlType* type = sp->queryElementType(name);
    if (!type)
    {
        name = tree->queryName();
        type = sp->queryElementType(name);
        if (!type)
        {
            StringBuffer method(name);
            if (method.length() > 7)
                method.setLength(method.length()-7);
            type = sp->queryElementType(method);
        }
    }

    if (type)
        filterXmlBySchema(tree,type,name,out);
    else
    {
        const char* value = tree->queryProp(NULL);
        UWARNLOG("Unknown xml tag ignored: <%s>%s</%s>", name, value?value:"", name);
    }
}

void EspHttpBinding::getXMLMessageTag(IEspContext& ctx, bool isRequest, const char *method, StringBuffer& tag)
{
    MethodInfoArray info;
    getQualifiedNames(ctx, info);
    for (unsigned i=0; i<info.length(); i++)
    {
        CMethodInfo& m = info.item(i);
        if (!stricmp(m.m_label, method))
        {
            tag.set(isRequest ? m.m_requestLabel : m.m_responseLabel);
            break;
        }
    }
    if (!tag.length())
        tag.append(method).append(isRequest ? "Request" : "Response");
}

// new way to generate soap message
void EspHttpBinding::getSoapMessage(StringBuffer& soapmsg, IEspContext& ctx, CHttpRequest* request, const char *serviceQName, const char *methodQName)
{
    StringBuffer reqName(serviceQName);
    reqName.append("Request");
    Owned<IRpcMessage> msg = new CRpcMessage(reqName.str());
    msg->setContext(&ctx);

    Owned<IRpcRequestBinding> rpcreq = createReqBinding(ctx, request, serviceQName, methodQName);
    rpcreq->serialize(*msg);

    StringBuffer req, tag, schema, filtered;
    msg->marshall(req, NULL);

    getServiceSchema(ctx, request, serviceQName, methodQName, getVersion(ctx), false, false, schema);

    getXMLMessageTag(ctx, true, methodQName, tag);
    filterXmlBySchema(req,schema,tag.str(),filtered);

    StringBuffer ns;
    soapmsg.appendf(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
        "<soap:Envelope xmlns:soap=\"http://schemas.xmlsoap.org/soap/envelope/\""
          " xmlns:SOAP-ENC=\"http://schemas.xmlsoap.org/soap/encoding/\""
          " xmlns=\"%s\">"
        " <soap:Body>%s </soap:Body></soap:Envelope>",
        generateNamespace(ctx, request, serviceQName, methodQName, ns).str(), filtered.str()
        );
}

void EspHttpBinding::getJsonMessage(StringBuffer& jsonmsg, IEspContext& ctx, CHttpRequest* request, const char *serviceQName, const char *methodQName)
{
    ESPSerializationFormat orig_format = ctx.getResponseFormat();
    ctx.setResponseFormat(ESPSerializationJSON);
    Owned<IRpcRequestBinding> rpcreq = createReqBinding(ctx, request, serviceQName, methodQName);
    CSoapRequestBinding* reqbind = dynamic_cast<CSoapRequestBinding*>(rpcreq.get());
    if (reqbind)
    {
        StringBuffer mime;
        reqbind->appendContent(&ctx, jsonmsg, mime);
    }
    ctx.setResponseFormat(orig_format);
}

int EspHttpBinding::onGetSoapBuilder(IEspContext &context, CHttpRequest* request, CHttpResponse* response,  const char *serv, const char *method)
{
    StringBuffer soapmsg, serviceQName, methodQName;

    if (!qualifyServiceName(context, serv, method, serviceQName, &methodQName)
        || methodQName.length()==0)
        throw createEspHttpException(HTTP_STATUS_BAD_REQUEST_CODE, "Bad Request", HTTP_STATUS_BAD_REQUEST);

    getSoapMessage(soapmsg,context,request,serviceQName,methodQName);

    //put all URL parameters into dest

    StringBuffer params;
    const char* excludes[] = {"soap_builder_",NULL};

    getEspUrlParams(context,params,excludes);

    VStringBuffer dest("%s/%s?%s", serviceQName.str(), methodQName.str(), params.str());

    VStringBuffer header("SOAPAction: \"%s\"\n", dest.str());
    header.append("Content-Type: text/xml; charset=UTF-8");

    IXslProcessor* xslp = getXmlLibXslProcessor();
    Owned<IXslTransform> xform = xslp->createXslTransform();
    xform->loadXslFromFile(StringBuffer(getCFD()).append("./xslt/soap_page.xsl").str());
    xform->setXmlSource("<xml/>", 6);

    // params
    xform->setStringParameter("serviceName", serviceQName.str());
    xform->setStringParameter("methodName", methodQName.str());
    xform->setStringParameter("soapbody", soapmsg.str());
    xform->setStringParameter("header", header.str());

    ISecUser* user = context.queryUser();
    bool inhouse = user && (user->getStatus()==SecUserStatus_Inhouse);
    xform->setParameter("inhouseUser", inhouse ? "true()" : "false()");

    VStringBuffer url("%s?%s", methodQName.str(), params.str());
    xform->setStringParameter("destination", url.str());
    const char* authMethod = context.getAuthenticationMethod();
    if (authMethod && !strieq(authMethod, "none") && ((context.getDomainAuthType() == AuthPerSessionOnly) || (context.getDomainAuthType() == AuthTypeMixed)))
    {
        xform->setParameter("showLogout", "1");
        const char* userId = context.queryUserId();
        if (!isEmptyString(userId))
            xform->setStringParameter("username", userId);
    }

    StringBuffer page;
    xform->transform(page);

    response->setContent(page);
    response->setContentType("text/html; charset=UTF-8");
    response->setStatus(HTTP_STATUS_OK);
    response->send();

    return 0;
}

int EspHttpBinding::onGetJsonBuilder(IEspContext &context, CHttpRequest* request, CHttpResponse* response,  const char *serv, const char *method)
{
    StringBuffer jsonmsg, serviceQName, methodQName;

    if (!qualifyServiceName(context, serv, method, serviceQName, &methodQName)
        || methodQName.length()==0)
        throw createEspHttpException(HTTP_STATUS_BAD_REQUEST_CODE, "Bad Request", HTTP_STATUS_BAD_REQUEST);

    getJsonMessage(jsonmsg,context,request,serviceQName,methodQName);

    //put all URL parameters into dest

    StringBuffer params;
    const char* excludes[] = {"json_builder_",NULL};
    getEspUrlParams(context,params,excludes);

    StringBuffer header("Content-Type: application/json");

    Owned<IXslProcessor> xslp = getXslProcessor();
    Owned<IXslTransform> xform = xslp->createXslTransform();
    xform->loadXslFromFile(StringBuffer(getCFD()).append("./xslt/wsecl3_jsontest.xsl").str());

    StringBuffer encodedMsg;
    StringBuffer srcxml;
    srcxml.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?><srcxml><jsonreq><![CDATA[");
    srcxml.append(encodeJSON(encodedMsg, jsonmsg.str())); //encode the whole thing for javascript embedding
    srcxml.append("]]></jsonreq></srcxml>");
    xform->setXmlSource(srcxml.str(), srcxml.length());
    xform->setStringParameter("showhttp", "true()");

    // params
    xform->setStringParameter("pageName", "JSON Test");
    xform->setStringParameter("serviceName", serviceQName.str());
    xform->setStringParameter("methodName", methodQName.str());
    xform->setStringParameter("header", header.str());
    xform->setStringParameter("jsonbody", encodedMsg.str());

    ISecUser* user = context.queryUser();
    bool inhouse = user && (user->getStatus()==SecUserStatus_Inhouse);
    xform->setParameter("inhouseUser", inhouse ? "true()" : "false()");

    StringBuffer destination;
    destination.appendf("%s?%s", methodQName.str(), params.str());
    xform->setStringParameter("destination", destination.str());
    const char* authMethod = context.getAuthenticationMethod();
    if (authMethod && !strieq(authMethod, "none") && ((context.getDomainAuthType() == AuthPerSessionOnly) || (context.getDomainAuthType() == AuthTypeMixed)))
    {
        xform->setParameter("showLogout", "1");
        const char* userId = context.queryUserId();
        if (!isEmptyString(userId))
            xform->setStringParameter("username", userId);
    }

    StringBuffer page;
    xform->transform(page);

    response->setContent(page);
    response->setContentType("text/html; charset=UTF-8");
    response->setStatus(HTTP_STATUS_OK);
    response->send();

    return 0;
}

int EspHttpBinding::onFeaturesAuthorize(IEspContext &context, MapStringTo<SecAccessFlags> & pmap, const char *serviceName, const char *methodName)
{
    if (!context.validateFeaturesAccess(pmap, false))
    {
        StringBuffer features;
        HashIterator iter(pmap);
        int index = 0;
        ForEach(iter)
        {
            IMapping &cur = iter.query();
            const char * key = (const char *)cur.getKey();
            SecAccessFlags val = *pmap.getValue(key);
            features.appendf("%s%s:%s", (index++ == 0 ? "" : ", "), key, getSecAccessFlagName(val));
        }
        throw MakeStringException(-1, "%s::%s access denied - Required features: %s.", serviceName, methodName, features.str());
    }
    return 0;
}

int EspHttpBinding::onGetInstantQuery(IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *serv, const char *method)
{
    return onGetNotFound(context, request,  response, serv);
}
int EspHttpBinding::onGetResult(IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *serv, const char *method, const char *pathex)
{
    return onGetNotFound(context, request,  response, serv);
}
int EspHttpBinding::onGetResultPresentation(IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *serv, const char *method, StringBuffer &xmlResult)
{
    return onGetNotFound(context, request,  response, serv);
}
int EspHttpBinding::onGetFile(IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *path)
{
    return onGetNotFound(context, request,  response, NULL);
}

int EspHttpBinding::onGetItext(IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *path)
{
    StringBuffer title;
    request->getParameter("text", title);
    StringBuffer content;
    if (checkInitEclIdeResponse(request, response))
        content.append("<!DOCTYPE html>"); //may be safe for all browsers? but better to be safe for now?
    content.append("<html><head>");
    if(title.length() > 0)
        content.appendf("<title>%s</title>", title.str());
    content.appendf("</head><body>"
        "<img src=\"files_/img/topurl.png\" onClick=\"top.location.href=parent.frames['imain'].location.href\" alt=\"No Frames\" width=\"13\" height=\"15\">"
        "&nbsp;&nbsp;<font size=+1><b>%s</b></font></body></html>", title.str());
    response->setContent(content.length(), content.str());
    response->setContentType("text/html");
    response->send();
    return 0;
}
int EspHttpBinding::onGetIframe(IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *path)
{
    StringBuffer title;
    request->getParameter("esp_iframe_title", title);
    StringBuffer content;
    if (checkInitEclIdeResponse(request, response))
        content.append("<!DOCTYPE html>"); //may be safe for all browsers? but better to be safe for now?
    content.append("<html><head>");
    if(title.length() > 0)
        content.appendf("<title>%s</title>", title.str());
    content.append("</head>");

    content.append("<frameset rows=\"35,*\" FRAMEPADDING=\"0\" PADDING=\"0\" SPACING=\"0\" FRAMEBORDER=\"0\">");
    content.appendf("<frame src=\"itext?text=%s\" name=\"ititle\" target=\"imain\" scrolling=\"no\"/>", title.str());

    //content.appendf("<frame name=\"imain\" target=\"main\" src=\"../%s?%s\" scrolling=\"auto\" frameborder=\"0\" noresize=\"noresize\"/>", path, request->queryParamStr());
    StringBuffer inner;
    request->getParameter("inner", inner);
    StringBuffer plainText;
    request->getParameter("PlainText", plainText);
    if (plainText.length() > 0)
        inner.appendf("&PlainText=%s", plainText.str());

    ESPLOG(LogNormal,"Inner: %s", inner.str());
    ESPLOG(LogNormal,"Param: %s", request->queryParamStr());
    content.appendf("<frame name=\"imain\" target=\"main\" src=\"%s\" scrolling=\"auto\" frameborder=\"0\" noresize=\"noresize\"/>", inner.str());
    content.append("</frameset>");
    content.append("</body></html>");

    response->setContent(content.length(), content.str());
    response->setContentType("text/html");
    response->send();
    return 0;
}
int EspHttpBinding::onGetContent(IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *serv, const char *method)
{
    return onGetNotFound(context, request,  response, serv);
}

int returnInternalServerError(IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *message)
{
    HtmlPage page("Enterprise Services Platform");
    page.appendContent(new CHtmlHeader(H1, "Internal Server Error"));
    if (!isEmptyString(message))
        page.appendContent(new CHtmlHeader(H2, message));

    StringBuffer content;
    page.getHtml(content);

    response->setContent(content.length(), content.str());
    response->setContentType("text/html; charset=UTF-8");
    response->setStatus(HTTP_STATUS_INTERNAL_SERVER_ERROR);
    response->send();
    return 0;
}

int EspHttpBinding::onGetConfig(IEspContext &context, CHttpRequest* request, CHttpResponse* response)
{
    ISecUser* user = context.queryUser();
    if (m_viewConfig || (user && (user->getStatus()==SecUserStatus_Inhouse)))
    {
        IDataMaskingProfile* profile = queryDataMaskingProfile("urn:hpcc:platform:configs", 1);
        if (nullptr == profile)
        {
            OERRLOG("Unable to query the configuration data masking profile urn:hpcc:platform:configs");
            return returnInternalServerError(context, request, response, "Unable to mask configuration values");
        }

        StringBuffer content;
        if (getESPContainer() && getESPContainer()->queryApplicationConfig())
        {
            ESPLOG(LogNormal, "Get config generated during application init");
            content.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
            if (context.queryRequestParameters()->hasProp("display"))
                content.append("<?xml-stylesheet type=\"text/xsl\" href=\"/esp/xslt/xmlformatter.xsl\"?>");
            toXML(getESPContainer()->queryApplicationConfig(), content);
        }
        else
        {
            ESPLOG(LogNormal, "Get config file: %s", m_configFile.get());
            xmlContentFromFile(m_configFile, "/esp/xslt/xmlformatter.xsl", content);
        }

        // Masking does not change the length of the content so we can use the const_cast to avoid a copy
        char *maskedContent = const_cast<char*>(content.str());
        profile->maskContent("xml", maskedContent, 0, content.length());
        response->setContent(maskedContent);
        response->setContentType(HTTP_TYPE_APPLICATION_XML_UTF8);
        response->setStatus(HTTP_STATUS_OK);
        response->send();
        return 0;
    }
    OERRLOG("Config access denied");
    return onGetNotFound(context, request, response, NULL);
}


int EspHttpBinding::onGetVersion(IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *service)
{
    StringBuffer verxml;
    StringBuffer srvQName;
    if (!qualifyServiceName(context, service, NULL, srvQName, NULL))
        return onGetNotFound(context, request, response, service);
    verxml.appendf("<VersionInfo><Service>%s</Service><Version>%.3f</Version></VersionInfo>", srvQName.str(), m_wsdlVer);

    response->setContent(verxml.str());
    response->setContentType(HTTP_TYPE_APPLICATION_XML_UTF8);
    response->setStatus(HTTP_STATUS_OK);
    response->send();
    return 0;
}

bool EspHttpBinding::getSchema(StringBuffer& schema, IEspContext &ctx, CHttpRequest* req, const char *service, const char *method,bool standalone)
{
    throw MakeStringException(-1, "getSchema deprecated in EspHttpBinding, use getServiceSchema instead");
}



void  EspHttpBinding::getServiceSchema(IEspContext& context, CHttpRequest* request, const char *serviceQName, const char *methodQName,
                                       double version, bool isWsdl, bool addAnnotations, StringBuffer &schema)
{
    IProperties *opts = context.queryRequestParameters();
    EsdlXslTypeId esdlXslType = EsdlXslToXsd;

    Owned<IEsdlDefinition> esdlDef = createEsdlDefinition(nullptr, nullptr);
    Owned<IEsdlDefinitionHelper> defHelper = createEsdlDefinitionHelper();

    StringBuffer xmlFilename;
    if (!getServiceXmlFilename(xmlFilename))
    {
        // Allow subclassed specialized implementation that doesn't use ESDL
        getSchema(schema, context, request, serviceQName, methodQName, true);
        return;
    }

    StringBuffer nstr;
    generateEsdlNamespace(context, request, serviceQName, methodQName, nstr);

    StringBuffer formattedVersion;
    formatVersion(version, formattedVersion);

    IProperties *params = createProperties();
    params->setProp("version", StringBuffer("'").append(formattedVersion).append("'"));
    params->setProp("tnsParam", StringBuffer("'").append(nstr).append("'").str());

    //
    // Selectively add parameters based on the type of schema requested
    if (isWsdl)
    {
        params->setProp( "create_wsdl", "true()" );
        StringBuffer location(m_wsdlAddress.str());
        if (request->queryParameters()->hasProp("wsdl_destination_path"))
            location.append(request->queryParameters()->queryProp("wsdl_destination_path"));
        else
            location.append('/').append(serviceQName).append("?ver_=").append(formattedVersion);
        params->setProp("location", StringBuffer("'").append(location).append("'").str());
        esdlXslType = EsdlXslToWsdl;
    }

    if (addAnnotations)
    {
        params->setProp( "all_annot_Param", "true()" );
    }

    std::string xmlFilePath(getCFD());
    xmlFilePath.append("esdl_files").append(PATHSEPSTR).append(xmlFilename.str());
    esdlDef->addDefinitionsFromFile(xmlFilePath.c_str());
    unsigned optFlags{DEPFLAG_COLLAPSE|DEPFLAG_ARRAYOF};
    Owned<IEsdlDefObjectIterator> structs = esdlDef->getDependencies(serviceQName, methodQName, ";", version, opts, optFlags );

    StringBuffer xlstFile(getCFD());
    xlstFile.append("xslt").append(PATHSEPSTR).append("esp_service_xml2xsd.xslt");

    defHelper->loadTransform(xlstFile, params, esdlXslType);
    defHelper->toWSDL(*structs, schema, esdlXslType, version, opts, nstr, optFlags);
}

int EspHttpBinding::onGetXsd(IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *service, const char *method)
{
    return getServiceWsdlOrXsd(context, request, response, service, method, false);
}

int EspHttpBinding::onGetWsdl(IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *service, const char *method)
{
    return getServiceWsdlOrXsd(context, request, response, service, method, true);
}

int EspHttpBinding::getServiceWsdlOrXsd(IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *service, const char *method, bool isWsdl)
{
    StringBuffer serviceQName;
    StringBuffer methodQName;

    if (!qualifyServiceName(context, service, method, serviceQName, &methodQName))
        return onGetNotFound(context, request,  response, service);

    double version = getVersion(context);

    StringBuffer schema;
    getServiceSchema(context, request, serviceQName, methodQName, version, isWsdl, false, schema);

    response->setContent(schema.length(), schema.str());
    response->setContentType(HTTP_TYPE_APPLICATION_XML_UTF8);
    response->setStatus(HTTP_STATUS_OK);
    response->send();
    return 0;
}


static void genSampleXml(StringStack& parent, IXmlType* type, StringBuffer& out, const char* tag, const char* ns=NULL)
{
    assertex(type!=NULL);

    const char* typeName = type->queryName();

    if (type->isComplexType())
    {
        if (typeName && std::find(parent.begin(),parent.end(),typeName) != parent.end())
            return; // recursive

        out.appendf("<%s", tag);
        if (ns)
            out.append(' ').append(ns);
        for (unsigned i=0; i<type->getAttrCount(); i++)
        {
            IXmlAttribute* attr = type->queryAttr(i);
            out.appendf(" %s='", attr->queryName());
            attr->getSampleValue(out);
            out.append('\'');
        }
        out.append('>');
        if (typeName)
            parent.push_back(typeName);

        int flds = type->getFieldCount();

        switch (type->getSubType())
        {
        case SubType_Complex_SimpleContent:
            assertex(flds==0);
            type->queryFieldType(0)->getSampleValue(out,tag);
            break;

        default:
            for (int idx=0; idx<flds; idx++)
                genSampleXml(parent,type->queryFieldType(idx),out,type->queryFieldName(idx));
            break;
        }

        if (typeName)
            parent.pop_back();
        out.appendf("</%s>",tag);
    }
    else if (type->isArray())
    {
        if (typeName && std::find(parent.begin(),parent.end(),typeName) != parent.end())
            return; // recursive

        const char* itemName = type->queryFieldName(0);
        IXmlType*   itemType = type->queryFieldType(0);
        if (!itemName || !itemType)
            throw MakeStringException(-1,"*** Invalid array definition: tag=%s, itemName=%s", tag, itemName?itemName:"NULL");

        StringBuffer item;
        if (typeName)
            parent.push_back(typeName);
        genSampleXml(parent,itemType,item,itemName);
        if (typeName)
            parent.pop_back();

        // gen two items
        out.appendf("<%s>%s%s</%s>", tag,item.str(),item.str(),tag);
    }
    else // simple type
    {
        out.appendf("<%s>", tag);
        type->getSampleValue(out,NULL);
        out.appendf("</%s>", tag);
    }
}

void EspHttpBinding::generateSampleXml(bool isRequest, IEspContext &context, CHttpRequest* request, StringBuffer &content, const char *serv, const char *method)
{
    StringBuffer schemaXml, element;
    getXMLMessageTag(context, isRequest, method, element);

    StringBuffer serviceQName;
    StringBuffer methodQName;

    if (!qualifyServiceName(context, serv, method, serviceQName, &methodQName))
    {
        content.appendf("<Error>generateSampleXml schema error: %s::%s</Error>", serv, method);
        return;
    }
    
    getServiceSchema(context, request, serviceQName, methodQName, getVersion(context), false, false, schemaXml);

    Owned<IXmlSchema> schema;
    IXmlType* type = nullptr;
    try
    {
        schema.setown(createXmlSchema(schemaXml));
        if (!schema)
        {
            content.appendf("<Error>generateSampleXml schema error: %s::%s</Error>", serv, method);
            return;
        }

        type = schema->queryElementType(element);
        if (!type)
        {
            content.appendf("<Error>generateSampleXml unknown type: %s in %s::%s</Error>", element.str(), serv, method);
            return;
        }
    }
    catch (IException *E)
    {
        StringBuffer msg;
        content.appendf("<Error>generateSampleXml Exception: %s in %s::%s</Error>", E->errorMessage(msg).str(), serv, method);
        E->Release();
        return;
    }
    StringStack parent;
    StringBuffer nsdecl("xmlns=\"");
    genSampleXml(parent,type, content, element, generateNamespace(context, request, serv, method, nsdecl).append('\"').str());
}

void EspHttpBinding::generateSampleXml(bool isRequest, IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *serv, const char *method)
{
    StringBuffer serviceName;
    StringBuffer methodName;
    if (!qualifyServiceName(context, serv, method, serviceName, (method) ? &methodName : nullptr))
        return;

    StringBuffer content;
    if (method && *method)
        generateSampleXml(isRequest, context, request, content, serv, method);
    else
    {
        MethodInfoArray methods;
        getQualifiedNames(context, methods);

        content.appendf("<Examples><%s>\n", isRequest ? "Requests" : "Responses");
        ForEachItemIn(i, methods)
            generateSampleXml(isRequest, context, request, content, serv, methods.item(i).m_label.str());
        content.appendf("\n</%s></Examples>", isRequest ? "Requests" : "Responses");
    }

    response->setContent(content.length(), content.str());
    response->setContentType(HTTP_TYPE_TEXT_XML_UTF8);
    response->setStatus(HTTP_STATUS_OK);
    response->send();
    return;
}

void EspHttpBinding::generateSampleJson(bool isRequest, IEspContext &context, CHttpRequest* request, StringBuffer &content, const char *serv, const char *method)
{
    StringBuffer schemaXml, element;
    getXMLMessageTag(context, isRequest, method, element);

    StringBuffer serviceQName;
    StringBuffer methodQName;

    if (!qualifyServiceName(context, serv, method, serviceQName, &methodQName))
    {
        content.appendf("<Error>generateSampleXml schema error: %s::%s</Error>", serv, method);
        return;
    }

    getServiceSchema(context, request, serviceQName, methodQName, getVersion(context), false, false, schemaXml);

    Owned<IXmlSchema> schema;
    IXmlType* type = nullptr;
    try
    {
        schema.setown(createXmlSchema(schemaXml));
        if (!schema)
        {
            content.appendf("{\"Error\": \"generateSampleJson schema error: %s::%s\"}", serv, method);
            return;
        }

        type = schema->queryElementType(element);
        if (!type)
        {
            content.appendf("{\"Error\": \"generateSampleJson unknown type: %s in %s::%s\"}", element.str(), serv, method);
            return;
        }
    }
    catch (IException *E)
    {
        StringBuffer msg;
        content.appendf("{\"Error\": \"generateSampleJson unknown type: %s in %s::%s\"}", E->errorMessage(msg).str(), serv, method);
        E->Release();
        return;
    }

    StringArray parentTypes;
    JsonHelpers::buildJsonMsg(parentTypes, type, content, element, NULL, REQSF_ROOT|REQSF_SAMPLE_DATA|REQSF_FORMAT);
}

void EspHttpBinding::generateSampleJson(bool isRequest, IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *serv, const char *method)
{
    StringBuffer serviceName;
    StringBuffer methodName;
    if (!qualifyServiceName(context, serv, method, serviceName, (method) ? &methodName : nullptr))
        return;

    StringBuffer content;
    if (method && *method)
        generateSampleJson(isRequest, context, request, content, serviceName, methodName);
    else
    {
        MethodInfoArray methods;
        getQualifiedNames(context, methods);
        content.appendf("{\"Examples\": {\"%s\": [\n", isRequest ? "Request" : "Response");
        ForEachItemIn(i, methods)
        {
            delimitJSON(content, true);
            generateSampleJson(isRequest, context, request, content, serviceName.str(), methods.item(i).m_label.str());
        }
        content.append("]}}\n");
    }

    response->setContent(content.length(), content.str());
    response->setContentType(HTTP_TYPE_TEXT_PLAIN_UTF8);
    response->setStatus(HTTP_STATUS_OK);
    response->send();
    return;
}

void EspHttpBinding::generateSampleXmlFromSchema(bool isRequest, IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *serv, const char *method, const char * schemaxml)
{
    StringBuffer serviceQName, methodQName;

    if (!qualifyServiceName(context, serv, method, serviceQName, &methodQName))
        return;

    StringBuffer element, schemaXmlbuff(schemaxml);
    getXMLMessageTag(context, isRequest, methodQName.str(), element);

    StringBuffer content("<?xml version=\"1.0\" encoding=\"UTF-8\"?>");
    if (context.queryRequestParameters()->hasProp("display"))
        content.append("<?xml-stylesheet type=\"text/xsl\" href=\"/esp/xslt/xmlformatter.xsl\"?>");

    if (!methodQName || !*methodQName)
    {
        StringBuffer label(isRequest ? "Requests" : "Responses");
        content.appendf("<Examples><%s>", label.str());
        MethodInfoArray methods;
        getQualifiedNames(context, methods);
        ForEachItemIn(i, methods)
        {
            generateSampleXml(isRequest, context, request, content, serviceQName.str(), methods.item(i).m_label.str());
        }
        content.appendf("</%s></Examples>", label.str());
    }
    else
    {
        Owned<IXmlSchema> schema = createXmlSchema(schemaXmlbuff);
        if (!schema.get())
            throw MakeStringException(-1, "Could not create XML Schema");

        IXmlType* type = schema->queryElementType(element);
        if (!type)
            throw MakeStringException(-1, "Unknown type: %s", element.str());

        StringStack parent;
        StringBuffer nsdecl("xmlns=\"");
        genSampleXml(parent,type, content, element, generateNamespace(context, request, serviceQName.str(), methodQName.str(), nsdecl).append('\"').str());
    }

    response->setContent(content.length(), content.str());
    response->setContentType(HTTP_TYPE_APPLICATION_XML_UTF8);
    response->setStatus(HTTP_STATUS_OK);
    response->send();
}

int EspHttpBinding::onGetReqSampleXml(IEspContext &ctx, CHttpRequest* request, CHttpResponse* response, const char *serv, const char *method)
{
    generateSampleXml(true, ctx, request, response, serv, method);
    return 0;
}

int EspHttpBinding::onGetRespSampleXml(IEspContext &ctx, CHttpRequest* request, CHttpResponse* response, const char *serv, const char *method)
{
    generateSampleXml(false, ctx, request, response, serv, method);
    return 0;
}


int EspHttpBinding::onGetReqSampleJson(IEspContext &ctx, CHttpRequest* request, CHttpResponse* response, const char *serv, const char *method)
{
    generateSampleJson(true, ctx, request, response, serv, method);
    return 0;
}

int EspHttpBinding::onGetRespSampleJson(IEspContext &ctx, CHttpRequest* request, CHttpResponse* response, const char *serv, const char *method)
{
    generateSampleJson(false, ctx, request, response, serv, method);
    return 0;
}

int EspHttpBinding::onStartUpload(IEspContext &ctx, CHttpRequest* request, CHttpResponse* response, const char *serv, const char *method)
{
    StringArray fileNames, files;
    Owned<IMultiException> me = MakeMultiException("FileSpray::UploadFile()");
    try
    {
        if (!ctx.validateFeatureAccess(FILE_UPLOAD, SecAccess_Full, false))
            throw MakeStringException(-1, "Permission denied.");

        StringBuffer netAddress, path;
        request->getParameter("NetAddress", netAddress);
        request->getParameter("Path", path);
        if (((netAddress.length() < 1) || (path.length() < 1)))
            request->readUploadFileContent(fileNames, files);
        else
            request->readContentToFiles(netAddress, path, fileNames);

        return onFinishUpload(ctx, request, response, serv, method, fileNames, files, NULL);
    }
    catch (IException* e)
    {
        me->append(*e);
    }
    catch (...)
    {
        me->append(*MakeStringExceptionDirect(-1, "Unknown Exception"));
    }

    //There is an exception. So close socket connection right after sending the response to avoid more file upload.
    response->setPersistentEligible(false);

    return onFinishUpload(ctx, request, response, serv, method, fileNames, files, me);
}

int EspHttpBinding::onFinishUpload(IEspContext &ctx, CHttpRequest* request, CHttpResponse* response,    const char *serv, const char *method,
                                   StringArray& fileNames, StringArray& files, IMultiException *me)
{
    response->setContentType("text/html; charset=UTF-8");
    StringBuffer content(
        "<html xmlns=\"http://www.w3.org/1999/xhtml\">"
            "<head>"
                "<meta http-equiv=\"Content-Type\" content=\"text/html; charset=utf-8\"/>"
                "<title>Enterprise Services Platform</title>"
            "</head>"
            "<body>"
                "<div id=\"DropzoneFileData\">");
    if (!me || (me->ordinality()==0))
        content.append("<br/><b>File has been uploaded.</b>");
    else
    {
        StringBuffer msg;
        IWARNLOG("Exception(s) in EspHttpBinding::onFinishUpload - %s", me->errorMessage(msg).append('\n').str());
        content.appendf("<br/><b>%s</b>", msg.str());
    }
    content.append("</div>"
            "</body>"
        "</html>");

    response->setContent(content.str());
    response->send();

    return 0;
}

int EspHttpBinding::onGetNotFound(IEspContext &context, CHttpRequest* request,  CHttpResponse* response, const char *service)
{
    HtmlPage page("Enterprise Services Platform");
    page.appendContent(new CHtmlHeader(H1, "Page Not Found"));

    StringBuffer content;
    page.getHtml(content);

    response->setContent(content.length(), content.str());
    response->setContentType("text/html; charset=UTF-8");
    response->setStatus(HTTP_STATUS_NOT_FOUND);

    response->send();

    return 0;
}

int EspHttpBinding::onGetException(IEspContext &context, CHttpRequest* request,  CHttpResponse* response, IException &e)
{
    HtmlPage page("Enterprise Services Platform");

    StringBuffer msg("Exception: ");
    msg.appendf(" %d ", e.errorCode());
    e.errorMessage(msg);

    page.appendContent(new CHtmlHeader(H1, msg.str()));

    StringBuffer content;
    page.getHtml(content);

    response->setContent(content.length(), content.str());
    response->setContentType("text/html; charset=UTF-8");
    response->setStatus(HTTP_STATUS_OK);

    response->send();

    return 0;
}

int EspHttpBinding::onGetRoot(IEspContext &context, CHttpRequest* request,  CHttpResponse* response)
{
    StringBuffer serviceName;
    getServiceName(serviceName);
    DBGLOG("CWsADLSoapBindingEx::onGetRoot");

    StringBuffer htmlStr;
    htmlStr.appendf(
        "<html>"
            "<head><meta http-equiv=\"Content-Type\" content=\"text/html; charset=utf-8\"><title>%s</title></head>"
            "<body><p align=\"center\"><font size=\"55\" color=\"#999999\">%s</font></p></body>"
        "</html>", serviceName.str(), serviceName.str());
    response->setContentType(HTTP_TYPE_TEXT_HTML_UTF8);
    response->setContent(htmlStr.length(), (const char*) htmlStr.str());
    response->send();

    return 0;
}

int EspHttpBinding::onGetIndex(IEspContext &context, CHttpRequest* request,  CHttpResponse* response, const char *service)
{
    StringBuffer serviceQName;
    StringBuffer methodQName;

    if (!qualifyServiceName(context, service, "", serviceQName, &methodQName))
    {
        return onGetNotFound(context, request,  response, service);
    }
    else
    {
        if (!request->queryParameters()->hasProp("legacy") && isRjsfPageAvailable(m_filespath))
            return sendRjsfPage(context, response);

        double ver = context.getClientVersion();
        if (ver<=0)
            ver = getWsdlVersion();
        StringBuffer formattedVersion;
        formatVersion(ver, formattedVersion);
        HtmlPage page("Enterprise Services Platform");

        page.appendContent(new CHtmlHeader(H1, serviceQName));

        const char* build_ver = getBuildVersion();
        VStringBuffer build("Version: %s, Build: %s", formattedVersion.str(), build_ver);
        page.appendContent(new CHtmlHeader(H2, build));

        StringBuffer urlParams;
        if (!getUrlParams(context.queryRequestParameters(),urlParams))
            urlParams.appendf("%cver_=%g",(urlParams.length()>0) ? '&' : '?', ver);

        StringBuffer wsLink;
        CHtmlList * list=NULL;
        MethodInfoArray methods;
        getQualifiedNames(context, methods);

        page.appendContent(new CHtmlText("For complete sets of example messages:<br/>"));
        list = (CHtmlList *)page.appendContent(new CHtmlList);
        list->appendContent(new CHtmlLink("XML Requests", wsLink.set(urlParams).append("&reqxml_").str()));
        list->appendContent(new CHtmlLink("XML Responses", wsLink.set(urlParams).append("&respxml_").str()));
        IProperties *parms = request->queryParameters();
        if (parms->hasProp("include_jsonreqs_"))
            list->appendContent(new CHtmlLink("JSON Requests", wsLink.set(urlParams).append("&reqjson_").str()));

        list->appendContent(new CHtmlLink("JSON Responses", wsLink.set(urlParams).append("&respjson_").str()));

        page.appendContent(new CHtmlText("The following operations are supported:<br/>"));

        //links to the form pages
        list = (CHtmlList *)page.appendContent(new CHtmlList);
        StringBuffer urlFormParams(urlParams);
        urlFormParams.append(urlFormParams.length()>0 ? "&form" : "?form");
        for(int i = 0, tot = methods.length(); i < tot; ++i)
        {
            CMethodInfo &method = methods.item(i);
            {
                wsLink.setf("%s%s", method.m_label.str(),urlFormParams.str());
                list->appendContent(new CHtmlLink(method.m_label.str(), wsLink.str()));
            }
        }

        page.appendContent(new CHtmlText("<br/>For a formal definition, please review the "));
        urlParams.append(urlParams.length()>0 ? "&wsdl" : "?wsdl");

        wsLink.clear().appendf("%s", urlParams.str());
        page.appendContent(new CHtmlLink("WSDL Definition", wsLink.str()));

        page.appendContent(new CHtmlText(" for this service, <br/><br/>or the individual WSDL definitions for each operation: "));

        //links to the individual WSDL pages
        list = (CHtmlList *)page.appendContent(new CHtmlList);
        for(int i = 0, tot = methods.length(); i < tot; ++i)
        {
            CMethodInfo &info = methods.item(i);
            {
                wsLink.clear().appendf("%s%s", info.m_label.str(),urlParams.str());
                list->appendContent(new CHtmlLink(info.m_label.str(), wsLink.str()));
            }
        }

        StringBuffer content;
        page.getHtml(content);

        response->setContent(content.length(), content.str());
        response->setContentType("text/html; charset=UTF-8");
        response->setStatus(HTTP_STATUS_OK);

        response->send();
    }

    return 0;
}

// Interestingly, only single quote needs to HTML escape.
// ", <, >, & don't need escape.
void EspHttpBinding::escapeSingleQuote(StringBuffer& src, StringBuffer& escaped)
{
    for (const char* p = src.str(); *p!=0; p++)
    {
        if (*p == '\'')
            escaped.append("&apos;");
        else
            escaped.append(*p);
    }
}

static bool isRjsfPageAvailable(const char *filesPath)
{
    StringBuffer filename(filesPath);
    addPathSepChar(filename).append("index-esp.html");
    return checkFileExists(filename.str());
}

sub_service EspHttpBinding::getSubServiceType(CHttpRequest *request, sub_service type) const
{
    if (type != sub_serv_xform || isRjsfPageAvailable(m_filespath))
        return type;

    IProperties *params = request->queryParameters();
    if (!params || params->hasProp("legacy"))
        return type;
    if (params->hasProp("wsdl") || params->hasProp("wsdl_ext"))
        return sub_serv_wsdl;
    if (params->hasProp("xsd"))
        return sub_serv_xsd;
    if (params->hasProp("reqxml_"))
        return sub_serv_reqsamplexml;
    if (params->hasProp("respxml_"))
        return sub_serv_respsamplexml;
    if (params->hasProp("reqjson_"))
        return sub_serv_reqsamplejson;
    if (params->hasProp("respjson_"))
        return sub_serv_respsamplejson;
    return type;
}

int EspHttpBinding::sendRjsfPage(IEspContext &context, CHttpResponse* response)
{
    StringBuffer filename(m_filespath);
    addPathSepChar(filename).append("index-esp.html");
    if (!setContentFromFile(context, *response, filename))
        throwStringExceptionV(-1, "Unable to load React service form: %s", filename.str());
    response->send();
    return 0;
}

//  The React form methods listed by the generic service index, independent of any onGetIndex override
bool EspHttpBinding::getRjsfMethods(IEspContext &context, const char *service, StringBuffer &serviceQName, StringBuffer &version, StringArray &methods)
{
    if (m_defaultSvcVersion.get() && !context.queryRequestParameters()->queryProp("ver_"))
        context.setClientVersion(atof(m_defaultSvcVersion));
    double ver = context.getClientVersion();
    if (ver<=0)
        ver = getWsdlVersion();
    context.setClientVersion(ver);
    StringBuffer methodQName;
    if (!qualifyServiceName(context, service, "", serviceQName, &methodQName))
        return false;
    formatVersion(ver, version);
    MethodInfoArray infos;
    getQualifiedNames(context, infos);
    ForEachItemIn(i, infos)
        methods.append(infos.item(i).m_label.str());
    return true;
}

bool EspHttpBinding::getRjsfServiceInfo(IEspContext &context, RjsfServiceInfo &info)
{
    getServiceName(info.name);
    if (info.name.isEmpty())
        return false;

    Owned<IEspContext> candidateContext = createEspContext(LINK(context.querySecureContextEx()));
    candidateContext->setRequestParameters(context.queryRequestParameters());
    candidateContext->setServiceName(info.name);
    bool hasRequestVersion = context.queryRequestParameters()->queryProp("ver_") != nullptr;
    candidateContext->setClientVersion(hasRequestVersion ? context.getClientVersion() : 0);

    // Preserve the request's security context, rather than rebinding its user to a different auth server.
    candidateContext->setUserID(context.queryUserId());
    candidateContext->setPassword(context.queryPassword());
    candidateContext->setRealm(context.queryRealm());
    candidateContext->setUser(LINK(context.queryUser()));
    candidateContext->setSecManger(LINK(context.querySecManager()));
    candidateContext->setResources(LINK(context.queryResources()));
    candidateContext->setFeatureAuthMap(LINK(context.queryAuthMap()));
    candidateContext->setSecuritySettings(LINK(context.querySecuritySettings()));
    candidateContext->setToBeAuthenticated(context.toBeAuthenticated());
    candidateContext->setAuthStatus(context.queryAuthStatus());
    candidateContext->setAuthenticationMethod(context.getAuthenticationMethod());
    candidateContext->setDomainAuthType(context.getDomainAuthType());
    candidateContext->setAuthError(context.getAuthError());

    return getRjsfMethods(*candidateContext, info.name, info.qualifiedName, info.version, info.methods);
}

int EspHttpBinding::onGetRjsf(IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *serv, const char *method)
{
    StringBuffer serviceQName;
    StringBuffer methodQName;
    if (!qualifyServiceName(context, serv, method, serviceQName, &methodQName))
        return onGetNotFound(context, request, response, serv);

    double ver = getVersion(context);
    StringBuffer schema;
    getServiceSchema(context, request, serviceQName, methodQName, ver, false, true, schema);

    StringBuffer formattedVersion;
    formatVersion(ver, formattedVersion);

    RjsfFormInfo info;
    info.service.set(serviceQName);
    info.method.set(methodQName);
    info.version.set(formattedVersion);
    info.requestElement.set(methodQName);
    StringBuffer operationNamespace;
    generateNamespace(context, request, serviceQName, methodQName, operationNamespace);
    info.operationNamespace.set(operationNamespace);
    StringBuffer jsonRequestRoot;
    getRjsfJsonRequestRoot(serviceQName, methodQName, jsonRequestRoot);
    info.requestRoot.set(jsonRequestRoot);
    VStringBuffer submitUrl("/%s/%s.json?ver_=%s", serviceQName.str(), methodQName.str(), formattedVersion.str());
    info.submitUrl.set(submitUrl);
    info.submitMethod.set("POST");

    StringBuffer text;
    getMethodHelp(context, serviceQName, methodQName, text);
    info.help.set(text);
    getMethodDescription(context, serviceQName, methodQName, text.clear());
    info.description.set(text);

    MethodInfoArray methods;
    getQualifiedNames(context, methods);
    ForEachItemIn(i, methods)
    {
        CMethodInfo &m = methods.item(i);
        if (strieq(m.m_label, methodQName))
        {
            info.requestLabel.set(m.m_requestLabel);
            info.soapRoot.set(m.m_requestLabel);
            break;
        }
    }

    StringBuffer content;
    try
    {
        buildRjsfEnvelope(content, schema, info);
    }
    catch (IException *e)
    {
        StringBuffer msg;
        e->errorMessage(msg);
        e->Release();
        content.clear().append("{\"error\":\"");
        encodeJSON(content, msg);
        content.append("\"}");
        response->setStatus(HTTP_STATUS_INTERNAL_SERVER_ERROR);
    }
    response->setContentType(HTTP_TYPE_JSON);
    response->setContent(content.str());
    response->send();
    return 0;
}

int EspHttpBinding::onGetXForm(IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *serv, const char *method)
{
    StringBuffer serviceQName;
    StringBuffer methodQName;

    if (!qualifyServiceName(context, serv, method, serviceQName, &methodQName))
    {
        return onGetNotFound(context, request,  response, serv);
    }
    else
    {
        if (!request->queryParameters()->hasProp("legacy") && isRjsfPageAvailable(m_filespath))
            return sendRjsfPage(context, response);

        // Fall back to default version if client doesn't specify- schema generation
        // needs a nonzero version to function properly.
        double ver = getVersion(context);
        StringBuffer schema;

        getServiceSchema(context, request, serviceQName, methodQName, ver, false, true, schema);

        StringBuffer page;
        IXslProcessor* xslp = getXmlLibXslProcessor();

        Owned<IXslTransform> xform = xslp->createXslTransform();
        xform->loadXslFromFile(StringBuffer(getCFD()).append("./xslt/gen_form.xsl").str());
        xform->setXmlSource(schema.str(), schema.length()+1);
        const char* authMethod = context.getAuthenticationMethod();
        if (authMethod && !strieq(authMethod, "none") && ((context.getDomainAuthType() == AuthPerSessionOnly) || (context.getDomainAuthType() == AuthTypeMixed)))
        {
            xform->setParameter("showLogout", "1");
            const char* userId = context.queryUserId();
            if (!isEmptyString(userId))
                xform->setStringParameter("username", userId);
        }

        // params
        xform->setStringParameter("serviceName", serviceQName);
        StringBuffer formattedVersion;
        formatVersion(ver, formattedVersion);
        xform->setStringParameter("serviceVersion", formattedVersion);

        StringBuffer methodExt(methodQName);
        if (context.queryRequestParameters()->hasProp("json"))
            methodExt.append(".json");
        xform->setStringParameter("methodName", methodExt);

        // pass params to form (excluding form and __querystring)
        StringBuffer xFormParams;
        // Preserve the client requested version in the form query params to propagate
        // the original intent of the request.
        if (!getUrlParams(context.queryRequestParameters(),xFormParams))
            xFormParams.appendf("%cver_=%g",(xFormParams.length()>0) ? '&' : '?', context.getClientVersion());
        xform->setStringParameter("queryParams", xFormParams.str());

        StringBuffer tmp,escaped;
        getMethodHelp(context, serviceQName, methodQName, tmp);
        escapeSingleQuote(tmp,escaped);
        xform->setStringParameter("methodHelp", escaped);

        getMethodDescription(context, serviceQName.str(), methodQName.str(), tmp.clear());
        escapeSingleQuote(tmp,escaped.clear());
        xform->setStringParameter("methodDesc", escaped);

        xform->setParameter("formOptionsAccess", m_formOptions?"1":"0");
        xform->setParameter("includeSoapTest", m_includeSoapTest?"1":"0");
        xform->setParameter("includeJsonTest", m_includeJsonTest?"1":"0");

        // set the prop noDefaultValue param
        IProperties* props = context.queryRequestParameters();
        bool formInitialized = false;
        if (props) {
            Owned<IPropertyIterator> it = props->getIterator();
            for (it->first(); it->isValid(); it->next()) {
                const char* key = it->getPropKey();
                if (*key=='.') {
                    formInitialized = true;
                    break;
                }
            }
        }
        xform->setParameter("noDefaultValue", formInitialized ? "1" : "0");

        MethodInfoArray info;
        getQualifiedNames(context, info);
        for (unsigned i=0; i<info.length(); i++)
        {
            CMethodInfo& m = info.item(i);
            if (stricmp(m.m_label, methodQName)==0)
            {
                xform->setStringParameter("requestLabel", m.m_requestLabel);
                break;
            }
        }
        xform->transform(page);
        response->setContentType("text/html");
        response->setContent(page.str());
    }

    response->send();

    return 0;
}

int EspHttpBinding::onGetForm(IEspContext &context, CHttpRequest* request, CHttpResponse* response, const char *serv, const char *method)
{
    return onGetXForm(context, request, response, serv, method);
}


int EspHttpBinding::formatHtmlResultSet(IEspContext &context, const char *serv, const char *method, const char *resultsXml, StringBuffer &html)
{
    Owned<IPropertyTree> ptree = createPTreeFromXMLString(resultsXml);

    Owned<IPropertyTreeIterator> exceptions = ptree->getElements("//Exception");
    ForEach(*exceptions.get())
    {
        IPropertyTree &xcpt = exceptions->query();
        html.appendf("<br/>Exception: <br/>Reported by: %s <br/>Message: %s <br/>",
            xcpt.queryProp("Source"), xcpt.queryProp("Message"));
    }

    Owned<IPropertyTreeIterator> datasets = ptree->getElements("//Dataset");
    ForEach(*datasets.get())
    {
        html.append("<table bordercolor=\"#808080\" border=\"1\" cellspacing=\"0\" cellpadding=\"0\" ><tr><td>");
        html.append("<table border=\"1\" bordercolor=\"#808080\" cellspacing=\"0\" cellpadding=\"0\" >");

        IPropertyTree &dset = datasets->query();

        //column headers
        IPropertyTree *row1 = dset.queryPropTree("Row[1]");
        if (row1)
        {
            html.append("<tr><td bgcolor=\"#808080\"><font face=\"Verdana\" size=\"2\">&nbsp;</font></td>");

            Owned<IPropertyTreeIterator> columns = row1->getElements("*");
            ForEach(*columns.get())
            {
                const char *title = columns->query().queryName();
                html.appendf("<td align=\"center\" bgcolor=\"#808080\"><font face=\"Verdana\" size=\"2\" color=\"#E0E0E0\"><b>%s</b></font></td>", (title!=NULL) ? title : "&nbsp;");
            }

            html.append("</tr>");
        }

        Owned<IPropertyTreeIterator> datarows = dset.getElements("Row");
        if (datarows)
        {
            int count=1;
            ForEach(*datarows.get())
            {
                IPropertyTree &row = datarows->query();
                Owned<IPropertyTreeIterator> columns = row.getElements("*");

                html.appendf("<td align=\"center\" bgcolor=\"#808080\"><font face=\"Verdana\" size=\"2\" color=\"#E0E0E0\"><b>%d</b></font></td>", count++);
                ForEach(*columns.get())
                {
                    const char *value = columns->query().queryProp(NULL);
                    html.appendf("<td align=\"center\" bgcolor=\"#E0E0E0\"><font face=\"Verdana\" size=\"2\" color=\"#000000\">%s</font></td>", (value!=NULL) ? value : "&nbsp;");
                }

                html.append("</tr>");
            }
        }

        html.append("</td></tr></table></table>");
    }

    return 0;
}


int EspHttpBinding::formatResultsPage(IEspContext &context, const char *serv, const char *method, StringBuffer &results, StringBuffer &page)
{
    StringBuffer serviceQName;
    StringBuffer methodQName;

    if (!qualifyServiceName(context, serv, method, serviceQName, &methodQName))
        return -1;

    page.append(
        "<html>"
            "<head>"
                "<meta http-equiv=\"Content-Type\" content=\"text/html; charset=utf-8\" />"
                "<title>ESP Service form</title>"
            "</head>"
            "<body>"
                //"<table border=\"0\" width=\"100%\" cellpadding=\"0\" cellspacing=\"0\" bgcolor=\"#000000\" height=\"108\">"
                //  "<tr>"
                //      "<td width=\"24%\" height=\"24\" bgcolor=\"#000000\">"
                //          "<img border=\"0\" src=\"/");
                //          page.append(serviceQName.str());
                //          page.append("/files_/logo.gif\" width=\"258\" height=\"108\" />"
                //      "</td>"
                //  "</tr>"
                //  "<tr>"
                //      "<td width=\"24%\" height=\"24\" bgcolor=\"#AA0000\">"
                //          "<p align=\"center\" />"
                //          "<b>"
                //              "<font color=\"#FFFFFF\" size=\"5\">Enterprise Services Platform<sup><font size=\"2\">TM</font></sup></font>"
                //          "</b>"
                //      "</td>"
                //  "</tr>"
                //"</table>"
                //"<br />"
                //"<br />"
                "<p align=\"center\" />"
                "<table cellSpacing=\"0\" cellPadding=\"1\" width=\"90%\" bgColor=\"#666666\" border=\"0\">"
                    "<tbody>"
                        "<tr align=\"middle\" bgColor=\"#666666\">"
                            "<td height=\"23\">"
                                "<p align=\"left\">"
                                    "<font color=\"#efefef\">");
                            page.appendf("<b>%s</b>", serviceQName.str());
                            page.append("</font>"
                                "</p>"
                            "</td>"
                        "</tr>"
                        "<tr bgColor=\"#ffcc66\">"
                            "<td height=\"3\">"
                                "<p align=\"left\">");

                            page.appendf("<b>&gt; %s Results</b>", methodQName.str());
                            page.append("</p>"
                            "</td>"
                        "</tr>"
                        "<TR bgColor=\"#666666\">"
                            "<TABLE cellSpacing=\"0\" width=\"90%\" bgColor=\"#efefef\" border=\"0\">"
                                "<TBODY>"
                                    "<TR>"
                                        "<TD vAlign=\"center\" align=\"left\">");
                                            page.append(results);
                                            page.append("</TD>"
                                    "</TR>"
                                "</TBODY>"
                            "</TABLE>"
                        "</TR>"
                    "</tbody>"
                "</table>"
                "<BR />"
            "</body>"
        "</html>");

    return 0;
}

bool EspHttpBinding::setContentFromFile(IEspContext &context, CHttpResponse &resp, const char *filepath)
{
    StringBuffer mimetype, etag, lastModified;
    MemoryBuffer content;
    bool modified = false;
    if (httpContentFromFile(filepath, mimetype, content, modified, lastModified, etag))
    {
        resp.setContent(content.length(), content.toByteArray());
        resp.setContentType(mimetype.str());
        return true;
    }
    return false;
}

void EspHttpBinding::onBeforeSendResponse(IEspContext& context, CHttpRequest* request, MemoryBuffer& content,
                                      const char *serviceName, const char* methodName)
{
    IProperties* params = request->queryParameters();
    if (params->hasProp("esp_validate"))
        validateResponse(context, request, content, serviceName, methodName);
    else if (params->hasProp("esp_sort_result"))
        sortResponse(context, request, content, serviceName, methodName);
}

void EspHttpBinding::validateResponse(IEspContext& context, CHttpRequest* request, MemoryBuffer& content,
                                      const char *service, const char* method)
{
    StringBuffer serviceQName;
    StringBuffer methodQName;

    if (!qualifyServiceName(context, service, method, serviceQName, &methodQName))
        return;

    StringBuffer xml,xsd;

    // name space
    StringBuffer ns;
    generateNamespace(context, request, serviceQName.str(), methodQName.str(), ns);

    // XML
    Owned<IPropertyTree> tree;
    try {
        tree.setown(createPTreeFromXMLString(content.length(), content.toByteArray()));
        // format it for better error message
        toXML(tree, xml, 1);

        //Hack: add default name space to XML
        const char* end = strstr(xml, "<?xml");
        if (end)
        {
            end = strstr(end+5, "?>");
            if (end)
                end = strchr(end+2, '>');
            if (!end)
                throw MakeStringException(-1,"Invalid response XML in processing instruction");
        }
        else
        {
            end = strchr(xml, '>');
            if (!end)
                throw MakeStringException(-1,"Can not find the root node");
            if (*(end-1)=='/')   // root is like: <xxx />
                end--;
        }

        int offset = end ? end-xml.str() : 0;
        StringBuffer tag(offset, xml.str());
        if (!strstr(tag, " xmlns="))
        {
            StringBuffer defNS;
            defNS.appendf(" xmlns=\"%s\"", ns.str());
            xml.insert(offset, defNS.str());
        }
    } catch (IException* e) {
        StringBuffer msg;
        IERRLOG("Unexpected error: parsing XML: %s", e->errorMessage(msg).str());
    }

    // schema
    getServiceSchema(context, request, serviceQName, methodQName, getVersion(context), false, false, xsd);

    // validation
    if (getEspLogLevel()>LogMax)
        DBGLOG("[VALIDATE] xml: %s\nxsd: %s\nns: %s",xml.str(), xsd.str(), ns.str());

    IXmlValidator* v = getXmlLibXmlValidator();

    v->setXmlSource(xml, strlen(xml));
    v->setSchemaSource(xsd, strlen(xsd));
    v->setTargetNamespace(ns);

    Owned<IPropertyTree> result = createPTree("ModifiedResponse");
    IPropertyTree* e = createPTree();
    try {
        v->validate();
        e->appendProp("Result", "No error found");
    } catch (IMultiException* me) {
        for (unsigned i=0; i<me->ordinality(); i++)
        {
            IException& item = me->item(i);
            StringBuffer s;
            e->addProp("Error", item.errorMessage(s).str());
        }
        me->Release();
    }
    result->addPropTree("SchemaValidation", e);

    result->addPropTree("OriginalResponse", LINK(tree));

    StringBuffer temp;
    toXML(result,temp,1);
    unsigned len = temp.length(); // This has to be done before temp.detach is called!
    content.setBuffer(len, temp.detach(), true);
}

void EspHttpBinding::sortResponse(IEspContext& context, CHttpRequest* request, MemoryBuffer& content,
                                      const char *serviceName, const char* methodName)
{
    ESPLOG(LogNormal,"Sorting Response XML...");

    try {
        StringBuffer result;
        StringBuffer respXML(content.length(), content.toByteArray());

        //sorting
        IXslProcessor* xslp = getXmlLibXslProcessor();

        Owned<IXslTransform> xform = xslp->createXslTransform();
        xform->loadXslFromFile(StringBuffer(getCFD()).append("./xslt/dict_sort.xsl").str());

        xform->setXmlSource(respXML,respXML.length());
        xform->transform(result);
        if (getEspLogLevel()>LogNormal)
            DBGLOG("XML sorted: %s", result.str());
        unsigned len = result.length();
        content.setBuffer(len, result.detach(), true);
    } catch (IException* e) {
        StringBuffer msg;
        IERRLOG("Unexpected error: parsing XML: %s", e->errorMessage(msg).str());
    }
}


#ifdef _USE_CPPUNIT
class CRjsfVersionTestBinding final : public EspHttpBinding
{
public:
    CRjsfVersionTestBinding(IPropertyTree *config) : EspHttpBinding(config, "test", "test")
    {
        setWsdlVersion(3.0);
    }

    virtual bool qualifyServiceName(IEspContext &context, const char *service, const char *method, StringBuffer &qualifiedService, StringBuffer *qualifiedMethod) override
    {
        qualifiedService.set(service);
        qualificationVersion = context.getClientVersion();
        return true;
    }

    virtual int getQualifiedNames(IEspContext &context, MethodInfoArray &methods) override
    {
        if (discoveryContext)
        {
            CPPUNIT_ASSERT(&context != discoveryContext);
            CPPUNIT_ASSERT(streq(context.queryServiceName(nullptr), "test"));
            CPPUNIT_ASSERT(context.queryRequestParameters() == discoveryContext->queryRequestParameters());
            CPPUNIT_ASSERT(context.queryUser() == discoveryContext->queryUser());
            CPPUNIT_ASSERT(context.querySecManager() == discoveryContext->querySecManager());
            CPPUNIT_ASSERT(context.queryResources() == discoveryContext->queryResources());
            CPPUNIT_ASSERT(context.queryAuthMap() == discoveryContext->queryAuthMap());
            CPPUNIT_ASSERT(context.querySecuritySettings() == discoveryContext->querySecuritySettings());
            CPPUNIT_ASSERT(streq(context.queryAuthStatus(), discoveryContext->queryAuthStatus()));
        }
        methods.append(*new CMethodInfo("Existing", "Existing", "ExistingResponse"));
        if (context.getClientVersion() >= 2.0)
            methods.append(*new CMethodInfo("New", "New", "NewResponse"));
        return methods.ordinality();
    }

    virtual int onGetRjsf(IEspContext &context, CHttpRequest *request, CHttpResponse *response, const char *service, const char *method) override
    {
        qualificationVersion = context.getClientVersion();
        return 0;
    }

    virtual StringBuffer &getServiceName(StringBuffer &name) override
    {
        return name.append("Test");
    }

    double qualificationVersion = 0;
    IEspContext *discoveryContext = nullptr;
};

class CRjsfDispatchTestBinding : public EspHttpBinding
{
public:
    CRjsfDispatchTestBinding(IPropertyTree *config) : EspHttpBinding(config, "test", "test")
    {
    }

    virtual bool qualifyServiceName(IEspContext &context, const char *service, const char *method, StringBuffer &qualifiedService, StringBuffer *qualifiedMethod) override
    {
        if (!strieq(service, "Test") || (!isEmptyString(method) && !strieq(method, "Existing")))
            return false;
        qualifiedService.set(service);
        if (qualifiedMethod)
            qualifiedMethod->set(method);
        return true;
    }

    virtual int getQualifiedNames(IEspContext &context, MethodInfoArray &methods) override
    {
        return 0;
    }
};

class CRjsfOverrideTestBinding final : public CRjsfDispatchTestBinding
{
public:
    using CRjsfDispatchTestBinding::CRjsfDispatchTestBinding;

    virtual int onGetIndex(IEspContext &context, CHttpRequest *request, CHttpResponse *response, const char *service) override
    {
        return 101;
    }

    virtual int onGetXForm(IEspContext &context, CHttpRequest *request, CHttpResponse *response, const char *service, const char *method) override
    {
        return 102;
    }
};

class CRjsfTestResponse final : public CHttpResponse
{
public:
    using CHttpResponse::CHttpResponse;

    virtual int send() override
    {
        return 0;
    }
};

class HttpBindingTests : public CppUnit::TestFixture
{
    CPPUNIT_TEST_SUITE(HttpBindingTests);
    CPPUNIT_TEST(testFormatVersionAtLeastTwoDecimals);
    CPPUNIT_TEST(testReactFormRouting);
    CPPUNIT_TEST(testReactTabRouting);
    CPPUNIT_TEST(testReactTabFallbackRouting);
    CPPUNIT_TEST(testReactDefaultServiceVersion);
    CPPUNIT_TEST(testReactEnvelopeDefaultServiceVersion);
    CPPUNIT_TEST(testReactServiceDiscoveryVersions);
    CPPUNIT_TEST(testReactServiceDiscoverySecurity);
    CPPUNIT_TEST(testReactVirtualHandlers);
    CPPUNIT_TEST(testReactVirtualFormHandler);
    CPPUNIT_TEST(testReactBaseHandlers);
    CPPUNIT_TEST(testReactLegacyIndex);
    CPPUNIT_TEST_SUITE_END();

    Owned<IFile> directory;
    Owned<IFile> page;
    Owned<IPropertyTree> reactConfig;

public:
    virtual void setUp() override
    {
        StringBuffer path, unique;
        getSystemTempDir(path);
        addPathSepChar(path).append("httpbinding-").append(genUUID(unique));
        directory.setown(createIFile(path));
        directory->createDirectory();
        VStringBuffer filename("%s/index-esp.html", directory->queryFilename());
        page.setown(createIFile(filename));
        {
            Owned<IFileIO> file = page->open(IFOcreate);
            file->write(0, 5, "React");
        }
        reactConfig.setown(createPTreeFromXMLString(
            "<EspProcess name=\"test\"><EspBinding name=\"test\" port=\"8010\"/></EspProcess>"));
        reactConfig->queryPropTree("EspBinding")->setProp("@baseFilesPath", directory->queryFilename());
    }

    virtual void tearDown() override
    {
        if (page)
            page->remove();
        if (directory)
            directory->remove();
    }

    void testReactVirtualHandlers()
    {
        checkReactVirtualHandler(false);
    }

    void testReactVirtualFormHandler()
    {
        checkReactVirtualHandler(true);
    }

    void checkReactVirtualHandler(bool form)
    {
        CRjsfOverrideTestBinding binding(reactConfig);
        Owned<ISocket> socket = ISocket::udp_create(0);
        for (const char *query : {"", "legacy"})
        {
            Owned<CHttpRequest> request = new CHttpRequest(*socket);
            request->setPath(form ? "/Test/Existing" : "/Test/");
            StringBuffer parameters(query);
            if (form)
                parameters.append("&form");
            request->parseQueryString(parameters);
            Owned<IEspContext> context = createEspContext();
            context->setRequestParameters(request->queryParameters());
            request->setOwnContext(context.getClear());
            Owned<CHttpResponse> response = new CRjsfTestResponse(*socket);
            int result = binding.onGet(request, response);
            CPPUNIT_ASSERT_EQUAL(form ? 102 : 101, result);
        }
    }

    void testReactBaseHandlers()
    {
        CRjsfDispatchTestBinding binding(reactConfig);
        Owned<ISocket> socket = ISocket::udp_create(0);
        for (const char *path : {"/Test/", "/Test/Existing", "/Test/NonExistentMethod", "/Missing/"})
        {
            Owned<CHttpRequest> request = new CHttpRequest(*socket);
            request->setPath(path);
            request->parseQueryString("form");
            Owned<IEspContext> context = createEspContext();
            context->setRequestParameters(request->queryParameters());
            request->setOwnContext(context.getClear());
            Owned<CHttpResponse> response = new CRjsfTestResponse(*socket);
            binding.onGet(request, response);
            StringBuffer status;
            response->getStatus(status);
            bool valid = streq(path, "/Test/") || streq(path, "/Test/Existing");
            CPPUNIT_ASSERT_EQUAL(std::string(valid ? HTTP_STATUS_OK : HTTP_STATUS_NOT_FOUND), std::string(status.str()));
            if (valid)
                CPPUNIT_ASSERT_EQUAL(std::string("React"), std::string(response->queryContent()));
        }
    }

    void testReactLegacyIndex()
    {
        CRjsfDispatchTestBinding binding(reactConfig);
        Owned<ISocket> socket = ISocket::udp_create(0);
        for (const char *query : {"legacy", ""})
        {
            Owned<CHttpRequest> request = new CHttpRequest(*socket);
            request->setPath("/Test/");
            request->parseQueryString(query);
            Owned<IEspContext> context = createEspContext();
            context->setRequestParameters(request->queryParameters());
            request->setOwnContext(context.getClear());
            Owned<CHttpResponse> response = new CRjsfTestResponse(*socket);
            binding.onGet(request, response);
            StringBuffer status;
            response->getStatus(status);
            CPPUNIT_ASSERT_EQUAL(std::string(HTTP_STATUS_OK), std::string(status.str()));
            CPPUNIT_ASSERT(strstr(response->queryContent(), "The following operations are supported"));
            page->remove();
        }
    }

    void testReactEnvelopeDefaultServiceVersion()
    {
        Owned<IPropertyTree> config = createPTreeFromXMLString(
            "<EspProcess name=\"test\"><EspBinding name=\"test\" port=\"8010\" defaultServiceVersion=\"1.5\"/></EspProcess>");
        auto binding = std::make_unique<CRjsfVersionTestBinding>(config);
        Owned<ISocket> socket = ISocket::udp_create(0);
        for (const char *query : {"rjsf_", "rjsf_&ver_=2.0"})
        {
            Owned<CHttpRequest> request = new CHttpRequest(*socket);
            request->setPath("/Test/Existing");
            request->parseQueryString(query);
            Owned<IEspContext> context = createEspContext();
            context->setRequestParameters(request->queryParameters());
            double expectedVersion = request->queryParameters()->hasProp("ver_") ? 2.0 : 1.5;
            context->setClientVersion(expectedVersion == 2.0 ? 2.0 : 0);
            request->setOwnContext(context.getClear());
            Owned<CHttpResponse> response = new CHttpResponse(*socket);
            binding->onGet(request, response);
            CPPUNIT_ASSERT_EQUAL(expectedVersion, binding->qualificationVersion);
        }
    }

    void testReactDefaultServiceVersion()
    {
        Owned<IPropertyTree> config = createPTreeFromXMLString(
            "<EspProcess name=\"test\"><EspBinding name=\"test\" port=\"8010\" defaultServiceVersion=\"1.5\"/></EspProcess>");
        auto binding = std::make_unique<CRjsfVersionTestBinding>(config);
        Owned<IEspContext> context = createEspContext();
        Owned<IProperties> parameters = createProperties();
        context->setRequestParameters(parameters);
        StringBuffer service, version;
        StringArray methods;
        CPPUNIT_ASSERT(binding->getRjsfMethods(*context, "Test", service, version, methods));
        CPPUNIT_ASSERT_EQUAL(std::string("1.50"), std::string(version.str()));
        CPPUNIT_ASSERT_EQUAL(1.5, context->getClientVersion());
        CPPUNIT_ASSERT_EQUAL(1.5, binding->qualificationVersion);
        CPPUNIT_ASSERT_EQUAL(1U, methods.ordinality());

        parameters->setProp("ver_", "2.0");
        context->setClientVersion(2.0);
        methods.kill();
        CPPUNIT_ASSERT(binding->getRjsfMethods(*context, "Test", service, version, methods));
        CPPUNIT_ASSERT_EQUAL(std::string("2.00"), std::string(version.str()));
        CPPUNIT_ASSERT_EQUAL(2.0, binding->qualificationVersion);
        CPPUNIT_ASSERT_EQUAL(2U, methods.ordinality());

        config->queryPropTree("EspBinding")->removeProp("@defaultServiceVersion");
        binding = std::make_unique<CRjsfVersionTestBinding>(config);
        parameters->removeProp("ver_");
        context->setClientVersion(0);
        methods.kill();
        CPPUNIT_ASSERT(binding->getRjsfMethods(*context, "Test", service, version, methods));
        CPPUNIT_ASSERT_EQUAL(std::string("3.00"), std::string(version.str()));
        CPPUNIT_ASSERT_EQUAL(3.0, context->getClientVersion());
        CPPUNIT_ASSERT_EQUAL(3.0, binding->qualificationVersion);
        CPPUNIT_ASSERT_EQUAL(2U, methods.ordinality());
    }

    void testReactServiceDiscoveryVersions()
    {
        Owned<IPropertyTree> config = createPTreeFromXMLString(
            "<EspProcess name=\"test\"><EspBinding name=\"test\" port=\"8010\" defaultServiceVersion=\"1.5\"/></EspProcess>");
        Owned<IEspContext> context = createEspContext();
        context->setServiceName("Original");
        context->setClientVersion(2.0);
        for (unsigned i = 0; i < 3; ++i)
        {
            if (i == 1)
                context->queryRequestParameters()->setProp("ver_", "2.0");
            else if (i == 2)
            {
                context->queryRequestParameters()->removeProp("ver_");
                config->queryPropTree("EspBinding")->removeProp("@defaultServiceVersion");
            }
            CRjsfVersionTestBinding binding(config);
            binding.discoveryContext = context;
            RjsfServiceInfo info;
            CPPUNIT_ASSERT(binding.getRjsfServiceInfo(*context, info));
            CPPUNIT_ASSERT_EQUAL(std::string("Test"), std::string(info.name.str()));
            CPPUNIT_ASSERT_EQUAL(std::string("Test"), std::string(info.qualifiedName.str()));
            CPPUNIT_ASSERT_EQUAL(std::string(i == 0 ? "1.50" : i == 1 ? "2.00" : "3.00"), std::string(info.version.str()));
            CPPUNIT_ASSERT_EQUAL(i == 0 ? 1U : 2U, info.methods.ordinality());
            CPPUNIT_ASSERT_EQUAL(std::string("Existing"), std::string(info.methods.item(0)));
            if (i != 0)
                CPPUNIT_ASSERT_EQUAL(std::string("New"), std::string(info.methods.item(1)));
            CPPUNIT_ASSERT_EQUAL(std::string("original"), std::string(context->queryServiceName(nullptr)));
            CPPUNIT_ASSERT_EQUAL(2.0, context->getClientVersion());
        }
    }

    void testReactServiceDiscoverySecurity()
    {
        Owned<IPropertyTree> config = createPTreeFromXMLString(
            "<EspProcess name=\"test\"><EspBinding name=\"test\" port=\"8010\"/></EspProcess>");
        CRjsfVersionTestBinding binding(config);
        Owned<IEspContext> context = createEspContext();
        Owned<ISecManager> manager = new CBaseSecurityManager;
        context->setSecManger(manager.getLink());
        context->setFeatureAuthMap(new CAuthMap);
        context->setResources(manager->createResourceList("request"));
        context->setUserID("request-user");
        context->setUser(manager->createUser("request-user"));
        context->setAuthStatus(AUTH_STATUS_OK);
        context->setSessionToken(1234);
        context->setSignature("request-signature");
        binding.discoveryContext = context;
        RjsfServiceInfo info;
        CPPUNIT_ASSERT(binding.getRjsfServiceInfo(*context, info));
        CPPUNIT_ASSERT_EQUAL(1234U, context->querySessionToken());
        CPPUNIT_ASSERT_EQUAL(std::string("request-signature"), std::string(context->querySignature()));
        CPPUNIT_ASSERT_EQUAL(std::string("request-user"), std::string(context->queryUser()->getName()));
    }

    void testReactTabRouting()
    {
        Owned<ISocket> socket = ISocket::udp_create(0);
        const char *tabs[] = {"soap", "json", "wsdl", "xsd", "reqxml_", "respxml_", "reqjson_", "restrequest", "respjson_"};
        for (const char *tab : tabs)
        {
            Owned<CHttpRequest> request = new CHttpRequest(*socket);
            request->setMethod(GET_METHOD);
            request->setHeader("Accept", "text/html,application/xhtml+xml");
            request->setPath("/WsWorkunits/WUDetails");
            request->parseQueryString(tab);
            sub_service type;
            request->getEspPathInfo(type, nullptr, nullptr, nullptr, false);
            CPPUNIT_ASSERT_EQUAL(sub_serv_xform, type);
        }
        for (const char *accept : {"text/html", "application/xml", "*/*"})
        {
            Owned<CHttpRequest> request = new CHttpRequest(*socket);
            request->setMethod(GET_METHOD);
            request->setHeader("Accept", accept);
            request->setPath("/WsWorkunits/WUDetails");
            request->parseQueryString(streq(accept, "text/html") ? "wsdl&legacy" : "wsdl");
            sub_service type;
            request->getEspPathInfo(type, nullptr, nullptr, nullptr, false);
            CPPUNIT_ASSERT_EQUAL(sub_serv_wsdl, type);
        }
    }

    void testReactTabFallbackRouting()
    {
        Owned<IPropertyTree> config = createPTreeFromXMLString(
            "<EspProcess name=\"test\"><EspBinding name=\"test\" port=\"8010\" baseFilesPath=\"/missing-react-assets\"/></EspProcess>");
        CRjsfVersionTestBinding binding(config);
        Owned<ISocket> socket = ISocket::udp_create(0);
        const char *parameters[] = {"wsdl", "wsdl_ext", "xsd", "reqxml_", "respxml_", "reqjson_", "respjson_", "form&legacy"};
        const sub_service expected[] = {
            sub_serv_wsdl, sub_serv_wsdl, sub_serv_xsd, sub_serv_reqsamplexml, sub_serv_respsamplexml,
            sub_serv_reqsamplejson, sub_serv_respsamplejson, sub_serv_xform
        };
        for (unsigned i = 0; i < sizeof(parameters) / sizeof(parameters[0]); ++i)
        {
            Owned<CHttpRequest> request = new CHttpRequest(*socket);
            request->setMethod(GET_METHOD);
            request->setHeader("Accept", "text/html,application/xhtml+xml");
            request->setPath("/WsWorkunits/WUDetails");
            request->parseQueryString(parameters[i]);
            CPPUNIT_ASSERT_EQUAL(expected[i], binding.getSubServiceType(request, sub_serv_xform));
        }
    }

    void testReactFormRouting()
    {
        const char *parameters[] = {"rjsf_", "form", "form_", "rjsf"};
        const sub_service expected[] = {sub_serv_rjsf, sub_serv_xform, sub_serv_form, sub_serv_query};
        Owned<ISocket> socket = ISocket::udp_create(0);
        for (unsigned i = 0; i < 4; ++i)
        {
            Owned<CHttpRequest> request = new CHttpRequest(*socket);
            request->setPath("/WsWorkunits/WUDetails");
            VStringBuffer query("ver_=2.12&%s", parameters[i]);
            request->parseQueryString(query);
            sub_service type;
            StringBuffer service, method;
            request->getEspPathInfo(type, nullptr, &service, &method, false);
            CPPUNIT_ASSERT_EQUAL(expected[i], type);
            CPPUNIT_ASSERT(strieq("WsWorkunits", service));
            CPPUNIT_ASSERT(strieq("WUDetails", method));
        }

        //  The standalone service page and its form / service list both route to the service index
        const char *indexParameters[] = {"form", "rjsf_"};
        for (const char *parameter : indexParameters)
        {
            Owned<CHttpRequest> request = new CHttpRequest(*socket);
            request->setPath("/WsWorkunits/");
            request->parseQueryString(parameter);
            sub_service type;
            StringBuffer service, method;
            request->getEspPathInfo(type, nullptr, &service, &method, false);
            CPPUNIT_ASSERT_EQUAL(sub_serv_index, type);
            CPPUNIT_ASSERT(strieq("WsWorkunits", service));
            CPPUNIT_ASSERT(method.isEmpty());
            CPPUNIT_ASSERT_EQUAL(true, request->queryParameters()->hasProp("rjsf_") == streq(parameter, "rjsf_"));
        }
    }

    void testFormatVersionAtLeastTwoDecimals()
    {
        StringBuffer formatted;

        formatVersion(1, formatted);
        CPPUNIT_ASSERT_EQUAL(std::string("1.00"), std::string(formatted.str()));

        formatVersion(1.0, formatted);
        CPPUNIT_ASSERT_EQUAL(std::string("1.00"), std::string(formatted.str()));

        formatVersion(1.2, formatted);
        CPPUNIT_ASSERT_EQUAL(std::string("1.20"), std::string(formatted.str()));

        formatVersion(1.234, formatted);
        CPPUNIT_ASSERT_EQUAL(std::string("1.23"), std::string(formatted.str()));

        formatVersion(10.230000000000001, formatted);
        const char *dot = strchr(formatted.str(), '.');
        CPPUNIT_ASSERT(dot != nullptr);

        unsigned decimals = formatted.length() - static_cast<unsigned>((dot - formatted.str()) + 1);
        CPPUNIT_ASSERT(decimals >= 2);
    }
};

CPPUNIT_TEST_SUITE_REGISTRATION(HttpBindingTests);
CPPUNIT_TEST_SUITE_NAMED_REGISTRATION(HttpBindingTests, "HttpBindingTests");
#endif
