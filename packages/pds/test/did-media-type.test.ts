import { afterEach, expect, it, vi } from "vitest";
import { DidResolver } from "../src/did-resolver";
import { env, worker } from "./helpers";

afterEach(() => {
	vi.unstubAllGlobals();
});

it.each([
	[
		"notifs.tangled.network",
		"#tangled_deliberi",
		"TangledDeliberi",
		"application/did+json",
	],
	[
		"api.tangled.org",
		"#tangled_indexer",
		"TangledIndexer",
		"Application/DID+JSON; charset=utf-8",
	],
])(
	"routes XRPC using the DID JSON representation from %s",
	async (host, id, type, mediaType) => {
		const did = `did:web:${host}`;
		const endpoint = `https://${host}`;
		const path = "/xrpc/org.example.getSettings";
		const upstream = vi
			.fn()
			.mockResolvedValueOnce(
				Response.json(
					{
						id: did,
						service: [{ id, type, serviceEndpoint: endpoint }],
					},
					{ headers: { "Content-Type": mediaType } },
				),
			)
			.mockResolvedValueOnce(Response.json({ ok: true }));
		vi.stubGlobal("fetch", upstream);
		const response = await worker.fetch(
			new Request(`http://pds.test${path}`, {
				headers: { "atproto-proxy": `${did}${id}` },
			}),
			env,
		);
		expect(response.status).toBe(200);
		expect(await response.json()).toEqual({ ok: true });
		const [url, options] = upstream.mock.calls[0];
		expect(String(url)).toBe(`${endpoint}/.well-known/did.json`);
		expect(options.redirect).toBe("manual");
		expect(options.signal).toBeDefined();
		expect(new Headers(options.headers).get("accept")).toContain(
			"application/did+json",
		);
		expect(upstream.mock.calls[1][0]).toBe(endpoint + path);
	},
);

it.each([
	"application/json",
	"application/did+ld+json",
	"application/did+json",
])("validates the requested DID for %s", async (type) => {
	const did = "did:web:example.com";
	vi.stubGlobal("fetch", async () =>
		Response.json({ id: did }, { headers: { "Content-Type": type } }),
	);
	const resolver = new DidResolver();
	expect(await resolver.resolve(did)).toMatchObject({ id: did });
	expect(await resolver.resolve("did:web:other.example")).toBeNull();
});
