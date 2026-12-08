import * as React from "react";
import { createRoot } from "react-dom/client";
import { FluentProvider, webLightTheme } from "@fluentui/react-components";
import { PortalRenderer } from "src/react/portalStore";
import { RjsfServicePage } from "./components/forms/RjsfServicePage";

const [service, method] = window.location.pathname.split("/").filter(Boolean).map(decodeURIComponent);
const container = document.getElementById("index-esp");
if (!container || !service) {
    throw new Error("Invalid ESP service form location");
}

document.title = method ? `${service} - ${method}` : service;
createRoot(container).render(
    <FluentProvider theme={webLightTheme}>
        <RjsfServicePage />
        <PortalRenderer />
    </FluentProvider>
);
