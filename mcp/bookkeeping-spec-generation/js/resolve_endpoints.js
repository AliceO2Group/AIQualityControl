#!/usr/bin/env node
/**
 * Builds the registry construct_http_to_bookkeeping.py calls once per process: every real GET
 * route @aliceo2/bookkeeping exposes (discover_routes.js) becomes a resource, with its
 * capabilities (discover_capabilities.js's discoverCapabilities()) and its description
 * (discoverCapabilities()'s sibling discoverAbout(), built from the handler's own leading JSDoc
 * comment, or failing that a phrase derived from the handler name itself) both discovered live.
 * Nothing here is hand-typed or hand-assigned: not the resource list, not the resource->handler
 * mapping, not the description, not the capabilities.
 *
 * `resourceKeyFromHandler` turns e.g. "RunsController.listRuns" into "runs", or
 * "LhcFillsController.listRuns" into "lhc_fills_runs" (prefixing with the controller name only
 * when the method name doesn't already carry that context -- otherwise "RunsController.listRuns",
 * "LhcFillsController.listRuns" and "TagsController.getRuns" would all collide on "runs"). A
 * rename upstream changes the derived key on the next run automatically.
 *
 * `FILTER_SCHEMA_BY_HANDLER` is the one hand-typed exception, and a small, previously-existing
 * one: build_query.js only has a real, live-validatable Joi schema wired up for 4 resources (see
 * its own SCHEMAS map) -- "logs" needs a schema.extract() special case because its filter isn't
 * exported standalone upstream, and "dataPasses" needs a hand-transcribed field list
 * (js/dataPassesFilterDto.js) because its filter is built inline in a controller and never
 * exported at all (see README.md). discoverCapabilities() can now see that several *other*
 * resources also have a real `filter` upstream -- but without a live schema wired into
 * build_query.js for them, accepting filters for them isn't safe yet, so they stay
 * filters: null here, same as before. Wiring one up is: add its schema to build_query.js's
 * SCHEMAS, then add one line here.
 *
 * Not every route Bookkeeping's router tree lists is actually well-formed -- e.g.
 * `TagsController.patchRun` is bound as a GET route in the real router source, but `patchRun`
 * doesn't exist in tags.controller.js's exports at all (a genuine dead/duplicate binding
 * upstream, alongside the real `getRuns` at the same path). A route like that fails capability
 * discovery (it can't find the function it's supposed to read) and is reported in `errors` but
 * left out of the registry -- a soft skip, not a fatal error, since there's no curated list left
 * to say this route was ever relied on. The one thing that *is* still fatal is a resource-name
 * collision: two real, well-formed routes deriving the same resource key would mean
 * `resourceKeyFromHandler` itself has a bug, not that upstream is messy, so that's surfaced
 * loudly rather than silently dropping one of the two.
 *
 * stdout: {"ok": true, "endpoints": {"<resource>": {"path", "pathParams", "about", "filters",
 *                                                    "sort", "sortSingle", "page", "query",
 *                                                    "requiredQuery", "include"}, ...},
 *          "errors": [{"handler", "message", "fatal"}, ...]}
 * `ok` is false only if `errors` contains a fatal entry (a resource-name collision).
 */

const { discoverRoutes } = require("./discover_routes.js");
const { discoverCapabilities, discoverAbout } = require("./discover_capabilities.js");

const FILTER_SCHEMA_BY_HANDLER = {
    "RunsController.listRuns": "runs",
    "LogsController.listLogs": "logs",
    "LhcFillsController.listLhcFills": "lhcFills",
    "DataPassesController.listDataPassesHandler": "dataPasses",
};

function toSnakeCase(name) {
    return name
        .replace(/([a-z0-9])([A-Z])/g, "$1_$2")
        .replace(/([A-Z]+)([A-Z][a-z])/g, "$1_$2")
        .toLowerCase()
        .replace(/^_+/, "");
}

function singularize(word) {
    if (word.endsWith("sses")) return word.slice(0, -2);
    if (word.endsWith("s") && !word.endsWith("ss")) return word.slice(0, -1);
    return word;
}

function stemWords(slug) {
    return new Set(slug.split("_").map(singularize));
}

function resourceKeyFromHandler(handler) {
    const hasNamespace = handler.includes(".");
    const method = hasNamespace ? handler.split(".").pop() : handler;
    const trimmed = method.replace(/Handler$/, "")
        .replace(/^(getAllBy|getAll|listAllBy|listAll|listBy|getBy|list|get)/, "");
    const methodSlug = toSnakeCase(trimmed);
    if (!hasNamespace) return methodSlug;

    const controllerSlug = toSnakeCase(handler.split(".")[0].replace(/Controller$/, ""));
    const methodWords = stemWords(methodSlug);
    const controllerWords = stemWords(controllerSlug);
    const contextAlreadyPresent = [...controllerWords].every((word) => methodWords.has(word));
    return contextAlreadyPresent ? methodSlug : `${controllerSlug}_${methodSlug}`;
}

function resolveEndpoints() {
    const routesByHandler = {};
    for (const route of discoverRoutes()) {
        if (route.method !== "get") continue;
        (routesByHandler[route.handler] ??= []).push(route);
    }

    const resolved = {};
    const errors = [];

    for (const [handler, matchesForHandler] of Object.entries(routesByHandler)) {
        let matches = matchesForHandler;
        if (matches.length > 1) {
            // Bookkeeping really does bind one handler at two paths in one known case
            // (RunsController.getRunByIdentifierHandler, also aliased at
            // /legacy/runs/{runId}) -- prefer whichever match isn't under /legacy/.
            const nonLegacy = matches.filter((m) => !m.path.includes("/legacy/"));
            if (nonLegacy.length === 1) matches = nonLegacy;
        }
        if (matches.length !== 1) {
            errors.push({
                handler,
                message: `resolved to ${matches.length} real GET routes, expected exactly 1`,
                fatal: false,
            });
            continue;
        }

        const resource = resourceKeyFromHandler(handler);
        if (resolved[resource]) {
            errors.push({
                handler,
                message: `derived resource name "${resource}" collides with handler ${resolved[resource].handler}`,
                fatal: true,
            });
            continue;
        }

        const route = matches[0];
        let capabilities;
        try {
            capabilities = discoverCapabilities(route);
        } catch (err) {
            errors.push({ handler, message: err.message, fatal: false });
            continue;
        }

        let about;
        try {
            about = discoverAbout(route);
        } catch (err) {
            about = handler; // never block exposure over a missing description
        }

        resolved[resource] = {
            handler, // kept only for the collision message above; stripped before returning below
            path: route.path,
            pathParams: [...route.path.matchAll(/\{(\w+)\}/g)].map((m) => m[1]),
            about,
            filters: FILTER_SCHEMA_BY_HANDLER[handler] || null,
            sort: capabilities.sort || [],
            sortSingle: !!capabilities.sortSingle,
            page: !!capabilities.page,
            query: capabilities.query || [],
            requiredQuery: capabilities.requiredQuery || [],
            include: capabilities.include || [],
        };
    }

    for (const entry of Object.values(resolved)) delete entry.handler;
    return { endpoints: resolved, errors };
}

module.exports = { resolveEndpoints };

if (require.main === module) {
    try {
        const { endpoints, errors } = resolveEndpoints();
        process.stdout.write(JSON.stringify({ ok: !errors.some((e) => e.fatal), endpoints, errors }));
    } catch (err) {
        process.stdout.write(JSON.stringify({ ok: false, endpoints: {}, errors: [{ error: err.stack, fatal: true }] }));
    }
}
