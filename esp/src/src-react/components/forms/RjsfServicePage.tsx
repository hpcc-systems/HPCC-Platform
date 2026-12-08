import * as React from "react";
import { Button, Dropdown, Link, MessageBar, MessageBarActions, MessageBarBody, MessageBarTitle, Option, Spinner, Subtitle2, makeStyles, mergeClasses, tokens } from "@fluentui/react-components";
import { scopedLogger } from "@hpcc-js/util";
import nlsHPCC from "src/nlsHPCC";
import { espEnvelopeUrl, fetchRjsfServiceLinks, fetchRjsfServices, rjsfOptionsFromUrl, rjsfServiceUrl, rjsfTabFromUrl, setRjsfTab, serviceWsdlUrl } from "../../comms/rjsf";
import type { RjsfTab } from "../../comms/rjsf";
import type { RjsfServiceInfo, RjsfServiceLink } from "../../comms/rjsf";
import { RjsfServiceForm } from "./RjsfServiceForm";
import { DockPanel, DockPanelItem, ResetableDockPanel } from "../../layouts/DockPanel";

const logger = scopedLogger("src-react/components/forms/RjsfServicePage.tsx");

const useStyles = makeStyles({
    root: {
        height: "100dvh",
        overflow: "hidden",
        // Layout restoration measures new tab bars before inserting their tabs.
        "& .lm-DockPanel-tabBar:not(:has(> .lm-TabBar-content > .lm-TabBar-tab:nth-child(2)))": {
            minHeight: "1px",
            maxHeight: "1px",
            "& .lm-TabBar-tab.lm-mod-current": {
                display: "none"
            }
        }
    },
    navigation: {
        display: "flex",
        flexDirection: "column",
        gap: tokens.spacingVerticalS,
        padding: tokens.spacingHorizontalS,
        height: "100%",
        boxSizing: "border-box",
        minHeight: "0",
        minWidth: "0"
    },
    list: {
        listStyleType: "none",
        margin: "0",
        padding: "0",
        overflowY: "auto",
        minHeight: "0"
    },
    services: {
        minWidth: "0",
        width: "100%"
    },
    link: {
        display: "block",
        flexShrink: 0,
        whiteSpace: "nowrap",
        overflow: "hidden",
        textOverflow: "ellipsis",
        padding: tokens.spacingHorizontalXS,
        fontSize: tokens.fontSizeBase200,
        "&[aria-current=page]": {
            backgroundColor: tokens.colorNeutralBackground3,
            color: tokens.colorNeutralForeground1,
            fontWeight: tokens.fontWeightSemibold
        }
    },
    serviceLink: {
        paddingBottom: tokens.spacingVerticalS,
        borderBottom: `${tokens.strokeWidthThin} solid ${tokens.colorNeutralStroke1}`
    },
    main: {
        height: "100%",
        minWidth: "0",
        minHeight: "0",
        overflow: "auto"
    },
    response: {
        display: "flex",
        flexDirection: "column",
        gap: tokens.spacingVerticalS,
        height: "100%",
        padding: tokens.spacingHorizontalXS,
        boxSizing: "border-box"
    },
    responseContent: {
        flex: "1",
        minHeight: "0"
    }
});

function locationParts(location: URL) {
    const [service = "", method] = location.pathname.split("/").filter(Boolean).map(decodeURIComponent);
    return { service, method };
}

function locationPort(location: URL | Location) {
    return Number(location.port || (location.protocol === "https:" ? 443 : 80));
}

function isCurrentOrigin(service: RjsfServiceInfo) {
    if (service.publicOrigin) return service.publicOrigin === window.location.origin;
    return `${service.protocol}:` === window.location.protocol && service.port === locationPort(window.location);
}

function serviceKey(service: RjsfServiceInfo) {
    return `${service.protocol}:${service.port}:${service.name}`;
}

function isSameBinding(service: RjsfServiceInfo, current: RjsfServiceInfo) {
    return service.protocol === current.protocol && service.port === current.port;
}

function serviceLabel(service: RjsfServiceInfo, current: RjsfServiceInfo) {
    return isSameBinding(service, current) ? service.name : `${service.name} (${service.protocol === current.protocol ? "" : service.protocol}:${service.port})`;
}

function textWidth(context: CanvasRenderingContext2D, element: Element, texts: string[]) {
    context.font = getComputedStyle(element).font;
    return Math.max(0, ...texts.map(text => context.measureText(text).width));
}

function horizontalPadding(element: Element) {
    const style = getComputedStyle(element);
    return parseFloat(style.paddingLeft) + parseFloat(style.paddingRight) + parseFloat(style.borderLeftWidth) + parseFloat(style.borderRightWidth);
}

//  Width required by the navigation pane to show its widest service / method name without truncation
function navigationWidth(nav: HTMLElement): number | undefined {
    const context = document.createElement("canvas").getContext("2d");
    if (!context) return undefined;
    const links = Array.from(nav.querySelectorAll<HTMLAnchorElement>("a[href]"));
    if (!links.length) return undefined;
    const list = nav.querySelector("ul");
    const scrollbar = list ? list.offsetWidth - list.clientWidth : 0;
    let width = textWidth(context, links[0], links.map(link => link.textContent ?? "")) + horizontalPadding(links[0]) + scrollbar;
    const dropdown = nav.querySelector<HTMLElement>(".fui-Dropdown");
    const button = dropdown?.querySelector<HTMLElement>("button");
    if (dropdown && button) {
        const options = JSON.parse(button.dataset.labels ?? "[]") as string[];
        const icon = button.querySelector(".fui-Dropdown__expandIcon")?.getBoundingClientRect().width ?? 20;
        width = Math.max(width, textWidth(context, button, options) + horizontalPadding(button) + icon + (dropdown.offsetWidth - button.offsetWidth) + 4);
    } else {
        const title = nav.querySelector("h2, span");
        if (title) width = Math.max(width, textWidth(context, title, [title.textContent ?? ""]));
    }
    return width ? Math.ceil(width + horizontalPadding(nav) + 1) : undefined;
}

//  Split sizes are relative to the space left after the splitter handles, so scale the current ratio by the required change
function resizeNavigation(dockPanel: ResetableDockPanel, nav: HTMLElement, width: number) {
    const current = nav.getBoundingClientRect().width;
    const layout = dockPanel.layout() as any;
    const sizes: number[] | undefined = layout?.main?.sizes;
    if (!current || layout?.main?.type !== "split-area" || layout.main.orientation !== "horizontal" || sizes?.length !== 2) return;
    const ratio = sizes[0] / (sizes[0] + sizes[1]);
    const newRatio = Math.min(Math.max(ratio * width / current, 0.05), 0.5);
    layout.main.sizes = [newRatio, 1 - newRatio];
    dockPanel.layout(layout);
}

export const RjsfServicePage: React.FunctionComponent = () => {
    const styles = useStyles();
    const [location, setLocation] = React.useState(() => new URL(window.location.href));
    const { service, method } = locationParts(location);
    const version = location.searchParams.get("ver_") ?? undefined;
    const optionsQuery = rjsfOptionsFromUrl(location).toString();
    const options = React.useMemo(() => new URLSearchParams(optionsQuery), [optionsQuery]);
    const legacyUrl = `/${encodeURIComponent(service)}/?${optionsQuery ? optionsQuery + "&" : ""}legacy`;
    const selectedTab = rjsfTabFromUrl(location);
    const prefill = JSON.stringify([...location.searchParams].filter(([key]) => key.startsWith(".")));
    const params = React.useMemo(() => Object.fromEntries(JSON.parse(prefill) as [string, string][]), [prefill]);
    const [serviceLinks, setServiceLinks] = React.useState<{ service: string, links: RjsfServiceLink[] }>({ service: "", links: [] });
    const links = React.useMemo(() => serviceLinks.service === service ? serviceLinks.links.map(link => {
        const url = setRjsfTab(new URL(link.href, window.location.href), selectedTab);
        return { ...link, href: url.pathname + url.search };
    }) : [], [service, serviceLinks, selectedTab]);
    const [loading, setLoading] = React.useState(true);
    const [error, setError] = React.useState<string>();
    const [retryCount, setRetryCount] = React.useState(0);
    const [services, setServices] = React.useState<RjsfServiceInfo[]>();
    const selectedLink = React.useRef<HTMLAnchorElement>(null);
    const [responseTarget, setResponseTarget] = React.useState<HTMLDivElement | null>(null);
    const [dockPanel, setDockPanel] = React.useState<ResetableDockPanel>();
    const [navigation, setNavigation] = React.useState<HTMLElement | null>(null);
    const fittedService = React.useRef<string>(undefined);

    //  Behind a proxy the page origin differs from the ESP binding, so fall back to a name match
    const currentService = React.useMemo(() => {
        const matches = services?.filter(item => item.name.toLowerCase() === service.toLowerCase());
        return matches?.find(isCurrentOrigin) ?? (matches?.length === 1 ? matches[0] : undefined);
    }, [service, services]);

    React.useEffect(() => {
        const onPopState = () => setLocation(new URL(window.location.href));
        window.addEventListener("popstate", onPopState);
        return () => window.removeEventListener("popstate", onPopState);
    }, []);

    React.useEffect(() => {
        document.title = method ? `${service} - ${method}` : service;
    }, [service, method]);

    React.useEffect(() => {
        selectedLink.current?.scrollIntoView({ block: "nearest" });
    }, [links, loading, method]);

    React.useEffect(() => {
        const controller = new AbortController();
        fetchRjsfServices(locationParts(new URL(window.location.href)).service, controller.signal, options).then(items => {
            if (!controller.signal.aborted) setServices(items);
        }).catch(err => {
            if (!controller.signal.aborted) {
                logger.warning(`Unable to list ESP services:  ${err instanceof Error ? err.message : String(err)}`);
                setServices([]);
            }
        });
        return () => controller.abort();
    }, [options]);

    React.useEffect(() => {
        const controller = new AbortController();
        setLoading(true);
        setError(undefined);
        fetchRjsfServiceLinks(service, version, controller.signal, options).then(items => {
            if (!controller.signal.aborted) setServiceLinks({ service, links: items });
        }).catch(err => {
            if (!controller.signal.aborted) {
                logger.error(err);
                setError(err instanceof Error ? err.message : String(err));
            }
        }).finally(() => {
            if (!controller.signal.aborted) setLoading(false);
        });
        return () => controller.abort();
    }, [service, version, retryCount, options]);

    //  A service without a method opens its first form
    React.useEffect(() => {
        if (!method && links.length) {
            const url = new URL(links[0].href, window.location.href);
            window.history.replaceState(null, "", url);
            setLocation(url);
        }
    }, [links, method]);

    //  Fit the navigation pane to its widest name once per service, leaving later splitter changes to the user
    React.useEffect(() => {
        if (!dockPanel || !navigation || services === undefined || loading || !links.length || fittedService.current === service) return;
        const frame = requestAnimationFrame(() => {
            const width = navigationWidth(navigation);
            if (width) {
                resizeNavigation(dockPanel, navigation, width);
                fittedService.current = service;
            }
        });
        return () => cancelAnimationFrame(frame);
    }, [dockPanel, navigation, services, loading, links, service]);

    const onNavigate = React.useCallback((event: React.MouseEvent<HTMLAnchorElement>) => {
        if (event.button !== 0 || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
        event.preventDefault();
        const url = new URL(event.currentTarget.href);
        if (url.href === window.location.href) return;
        window.history.pushState(null, "", url);
        setLocation(url);
    }, []);

    const onTabSelect = React.useCallback((tab: RjsfTab, replace = false) => {
        const url = setRjsfTab(new URL(window.location.href), tab);
        if (url.href === window.location.href) return;
        if (replace) window.history.replaceState(null, "", url);
        else window.history.pushState(null, "", url);
        setLocation(url);
    }, []);

    const onServiceSelect = React.useCallback((_: unknown, data: { optionValue?: string }) => {
        const selected = services?.find(item => serviceKey(item) === data.optionValue);
        if (!selected || !currentService || selected === currentService) return;
        const target = isSameBinding(selected, currentService) ? { ...selected, protocol: window.location.protocol.slice(0, -1) as RjsfServiceInfo["protocol"], port: locationPort(window.location) } : selected;
        const url = setRjsfTab(new URL(rjsfServiceUrl(target)), selectedTab);
        if (url.origin === window.location.origin) {
            window.history.pushState(null, "", url);
            setLocation(url);
        } else {
            window.location.assign(url.href);
        }
    }, [currentService, services, selectedTab]);

    return <div className={styles.root}>
        <DockPanel hideSingleTabs onCreate={setDockPanel}>
            <DockPanelItem key="forms" title={nlsHPCC.FormReact} padding={0}>
                <nav className={styles.navigation} aria-label={`${service} ${nlsHPCC.FormReact}`} ref={setNavigation}>
                    {currentService ?
                        <Dropdown className={styles.services} aria-label={nlsHPCC.Services} value={currentService.name} selectedOptions={[serviceKey(currentService)]} onOptionSelect={onServiceSelect} data-labels={JSON.stringify(services!.map(item => serviceLabel(item, currentService)))}>
                            {services!.map(item => <Option key={serviceKey(item)} value={serviceKey(item)} text={serviceLabel(item, currentService)}>{serviceLabel(item, currentService)}</Option>)}
                        </Dropdown> :
                        <Subtitle2>{service}</Subtitle2>
                    }
                    <Link className={styles.link} href={legacyUrl}>{nlsHPCC.Legacy}</Link>
                    <Link className={mergeClasses(styles.link, styles.serviceLink)} href={serviceWsdlUrl(service, version, options)} target="_blank" rel="noopener noreferrer" title={`${service} ${nlsHPCC.WSDL}`}>{nlsHPCC.WSDL}</Link>
                    {loading ? <Spinner size="tiny" label={nlsHPCC.Loading} /> : error ?
                        <MessageBar intent="error">
                            <MessageBarBody>
                                <MessageBarTitle>{nlsHPCC.ReactFormsLoadFailed}</MessageBarTitle>
                                {error}
                            </MessageBarBody>
                            <MessageBarActions>
                                <Button onClick={() => setRetryCount(count => count + 1)}>{nlsHPCC.Retry}</Button>
                            </MessageBarActions>
                        </MessageBar> :
                        <ul className={styles.list}>
                            {links.map(link => <li key={link.method}>
                                <Link ref={link.method === method ? selectedLink : undefined} className={styles.link} href={link.href} title={link.method} aria-current={link.method === method ? "page" : undefined} onClick={onNavigate}>
                                    {link.method}
                                </Link>
                            </li>)}
                        </ul>
                    }
                </nav>
            </DockPanelItem>
            <DockPanelItem key="form" title={nlsHPCC.Form} location="split-right" relativeTo="forms" padding={0}>
                <main className={styles.main}>
                    {method && <RjsfServiceForm envelopeUrl={espEnvelopeUrl(service, method, version, options)} params={params} responseTarget={responseTarget} selectedTab={selectedTab} onTabSelect={onTabSelect} />}
                </main>
            </DockPanelItem>
            <DockPanelItem key="response" title={nlsHPCC.Response} location="split-bottom" relativeTo="form" padding={0}>
                <section className={styles.response} aria-label={nlsHPCC.Response}>
                    <div className={styles.responseContent} ref={setResponseTarget} />
                </section>
            </DockPanelItem>
        </DockPanel>
    </div>;
};
