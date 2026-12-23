import { afterEach, expect, it, vi } from "vitest";
import { DidResolver } from "../../src/did-resolver";

afterEach(() => {
	vi.unstubAllGlobals();
});

const did = "did:web:example.com";
const valid = JSON.stringify({ id: did });
it.each([
	[
		"wrong DID",
		JSON.stringify({ id: "did:web:other.example" }),
		200,
		"application/did+json",
	],
	[
		"invalid schema",
		JSON.stringify({ id: did, service: 123 }),
		200,
		"application/did+json",
	],
	["malformed JSON", "{", 200, "application/did+json"],
	[
		"oversized document",
		valid + " ".repeat(20 * 1024),
		200,
		"application/did+json",
	],
	["redirect", valid, 302, "application/did+json"],
	["HTTP error", valid, 404, "application/did+json"],
	["unrelated JSON", valid, 200, "application/problem+json"],
	["lookalike", valid, 200, "application/did+jsonx"],
])("rejects %s", async (_, body, status, type) => {
	vi.stubGlobal(
		"fetch",
		async () =>
			new Response(body, { status, headers: { "Content-Type": type } }),
	);
	expect(await new DidResolver().resolve(did)).toBeNull();
});
