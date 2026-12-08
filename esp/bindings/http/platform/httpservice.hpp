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

#ifndef _HTTPSERVICE_HPP__
#define _HTTPSERVICE_HPP__

//Jlib
#include "jiface.hpp"
#include "jstring.hpp"
#include "jsocket.hpp"

//SCM Interfaces
#include "esp.hpp"
#include "soapesp.hpp"

//ESP Bindings
#include "http/platform/httptransport.ipp"
#include "SOAP/Platform/soapbind.hpp"
#include "SOAP/Platform/soapmessage.hpp"

#include "espsession.ipp"
#include "jhash.hpp"

typedef enum espAuthState_
{
    authUnknown,
    authRequired,
    authProvided,
    authSucceeded,
    authPending,
    authTaskDone,
    authFailed
} EspAuthState;

struct EspAuthRequest
{
    IEspContext* ctx;
    EspHttpBinding* authBinding;
    IProperties* requestParams;
    StringBuffer httpPath, httpMethod, serviceName, methodName;
    sub_service stype = sub_serv_unknown;
    bool isSoapPost;
};

class CESPCookieVerification : public CInterface
{
public:
    StringAttr cookieName, cookieValue, valid, verificationDetails;

    CESPCookieVerification(const char* name, const char* value) : cookieName(name), cookieValue(value), valid("false") { };
};

interface IRemoteConnection;
class CEspHttpServer : implements IHttpServerService, public CInterface
{
    bool isSSL = false;
    bool shouldClose = false;
    CriticalSection critDaliSession{SYNC_LOCATION};
    ISocketReturner* m_socketReturner = nullptr;
protected:
    ISocket&                m_socket;
    Owned<CHttpRequest>     m_request;
    Owned<CHttpResponse>    m_response;
    CEspApplicationPort*    m_apport;
    Owned<IEspRpcBinding>   m_defaultBinding;

    bool m_viewConfig;
    int m_MaxRequestEntityLength;
    time_t lastSessionCleanUpTime = 0;

    int unsupported();
    int unsupported(StringBuffer& httpRequestMethod);
    EspHttpBinding* getBinding();
    EspAuthState checkUserAuth();
    void readAuthRequest(EspAuthRequest& req);
    EspAuthState preCheckAuth(EspAuthRequest& authReq);
    void readTempCookieToContext(IEspContext* ctx, bool setUserIDAsName);
    void addTempCookie(IEspContext* ctx);
    void readDomainAuthDataFromSecureContext(IEspContext* ctx, IPropertyTree* tree);
    void setDomainAuthDataInSecureContext(IEspContext* ctx, IPropertyTree* tree);
    EspAuthState verifyCookies(EspAuthRequest& authReq);
    void verifyCookie(EspAuthRequest& authReq, CESPCookieVerification& cookie);
    bool verifyESPSessionIDCookie(EspAuthRequest& authReq);
    void verifyESPUserNameCookie(EspAuthRequest& authReq, CESPCookieVerification& cookie);
    void verifyESPAuthenticatedCookie(EspAuthRequest& authReq, CESPCookieVerification& cookie);
    void sendVerifyCookieResponse(EspAuthRequest& authReq, CIArrayOf<CESPCookieVerification>& cookies);

    EspAuthState checkUserAuthPerRequest(EspAuthRequest& authReq);
    EspAuthState checkUserAuthPerSession(EspAuthRequest& authReq, StringBuffer& authorizationHeader);
    EspAuthState authNewSession(EspAuthRequest& authReq, const char* _userName, const char* _password, const char* sessionStartURL, bool unlock);
    EspAuthState authExistingSession(EspAuthRequest& req, const char* sessionID);
    void logoutSession(EspAuthRequest& authReq, const char* sessionID, IPropertyTree* domainSessions, bool lock);
    void askUserLogin(EspAuthRequest& authReq, const char* msg);
    bool changeRedirectURL(EspAuthRequest& authReq);
    EspAuthState handleUserNameOnlyMode(EspAuthRequest& authReq);
    EspAuthState handleAuthFailed(bool sessionAuth, EspAuthRequest& authReq, bool unlock, const char* msg);
    EspHttpBinding* getEspHttpBinding(EspAuthRequest& req);
    bool isAuthRequiredForBinding(EspAuthRequest& req);
    void authOptionalGroups(EspAuthRequest& req);
    const char* createHTTPSession(IEspContext* ctx, EspHttpBinding* authBinding, const char* userID, const char* loginURL, StringBuffer& sessionID);
    void timeoutESPSessions(EspHttpBinding* authBinding, IPropertyTree* espSessions);
    void addCookie(const char* cookieName, const char *cookieValue, int maxAgeSec, bool httpOnly);
    void clearCookie(const char* cookieName);
    void clearSessionCookies(EspAuthRequest& authReq);
    const char* readCookie(const char* cookieName, StringBuffer& cookieValue);
    void sendLockResponse(bool lock, bool error, const char* msg);
    void sendAuthorizationMsg(EspAuthRequest& authReq);
    void sendGetAuthTypeResponse(EspAuthRequest& authReq, const char* authType);
    void createGetSessionTimeoutResponse(StringBuffer& resp, ESPSerializationFormat format, IPropertyTree* sessionTree);
    void resetSessionTimeout(EspAuthRequest& authReq, const char* sessionID, StringBuffer& resp, ESPSerializationFormat format, IPropertyTree* sessionTree);
    void sendException(EspAuthRequest& authReq, unsigned code, const char* msg);
    void sendInternalError(bool loggedDetails);
    void sendMessage(const char* msg, const char* msgType);
    void sendSessionReloadHTMLPage(IEspContext* ctx, EspAuthRequest& authReq, const char* msg);
    bool isServiceMethodReq(EspAuthRequest& authReq, const char* serviceName, const char* methodName);
    IRemoteConnection* getSDSConnection(const char* xpath, unsigned mode, unsigned timeout);
    bool isMalformedUserName(const char *userName);

    void traceRequest(IEspContext* ctx, const char* normalizedMethod);

public:
    IMPLEMENT_IINTERFACE;

    CEspHttpServer(ISocket& sock, CEspApplicationPort& apport, bool viewConfig, int maxRequestEntityLength);
    virtual ~CEspHttpServer();

    //IEspService
    bool init(const char * name, const char * type, IPropertyTree * cfg, const char * process)
    {
        return true;
    }

    virtual int processRequest();

    virtual int onPost();
    virtual int onGet();
    virtual int onOptions();

    virtual int onGetFile(CHttpRequest* request, CHttpResponse* response, const char *path);
    virtual int onGetXslt(CHttpRequest* request, CHttpResponse* response, const char *path);

    virtual int onGetBuildSoapRequest(CHttpRequest* request, CHttpResponse* response);
    virtual int onGetApplicationFrame(CHttpRequest* request, CHttpResponse* response, IEspContext* ctx);
    virtual int onGetTitleBar(CHttpRequest* request, CHttpResponse* response);
    virtual int onGetNavWindow(CHttpRequest* request, CHttpResponse* response);
    virtual int onGetDynNavData(CHttpRequest* request, CHttpResponse* response);
    virtual int onGetNavEvent(CHttpRequest* request, CHttpResponse* response);
    virtual int onGetMainWindow(CHttpRequest* request, CHttpResponse* response);
    int onGetRjsfServices(IEspContext &ctx, EspHttpBinding &binding, const char *service);
#ifdef _USE_OPENLDAP
    virtual int onUpdatePasswordInput(CHttpRequest* request, CHttpResponse* response);
    virtual int onUpdatePassword(CHttpRequest* request, CHttpResponse* response);
#endif

    virtual const char * getServiceType() {return "HttpServer";};
    bool persistentEligible();
    void setIsSSL(bool _isSSL) { isSSL = _isSSL; };
    void setShouldClose(bool should) { shouldClose = should; }
    void setSocketReturner(ISocketReturner* returner)
    {
        m_socketReturner = returner;
        m_request->setSocketReturner(returner);
        m_response->setSocketReturner(returner);
    }
    IEspContext* queryContext() {return m_request->queryContext();}
};


#endif
