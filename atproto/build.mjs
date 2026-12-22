// Use the five Zod consumers from bluesky-social/atproto#6145 as a unit.
// Never execute install hooks or build scripts from the PR archive.
import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { readFileSync, rmSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { createRequire } from "node:module";

const commit = "12406628263400b6ec7d25a22ec62bb3f7f7004f";
const sha256 =
	"56d1dcb3028bdb2003af61257006c7914e4d457d43b8dd1b9d6b0b6976ab93aa";
const archive = execFileSync(
	"curl",
	[
		"-fsSL",
		"--retry",
		"3",
		`https://codeload.github.com/bluesky-social/atproto/tar.gz/${commit}`,
	],
	{ maxBuffer: 20_000_000 },
);
if (createHash("sha256").update(archive).digest("hex") !== sha256)
	throw Error("ATProto archive integrity mismatch");
const root = `atproto-${commit}`;
const license = execFileSync("tar", ["-xzO", `${root}/LICENSE-MIT.txt`], {
	input: archive,
});
const tsc = createRequire(import.meta.url).resolve("typescript/bin/tsc");
for (const path of [
	"did",
	"oauth/jwk",
	"oauth/oauth-types",
	"common-web",
	"repo",
]) {
	const cwd = fileURLToPath(
		new URL(`./${path.split("/").at(-1)}/`, import.meta.url),
	);
	for (const generated of ["src", "dist"])
		rmSync(cwd + generated, { recursive: true, force: true });
	execFileSync(
		"tar",
		[
			"-xz",
			`--strip-components=${path.split("/").length + 2}`,
			`${root}/packages/${path}/src`,
		],
		{ cwd, input: archive },
	);
	writeFileSync(cwd + "LICENSE-MIT.txt", license);
	// PR #6145 indexes RepoContents with an unchecked string. Validate the NSID
	// at the data-key boundary instead of weakening the compiler's checks.
	if (path === "repo") {
		const file = cwd + "src/util.ts";
		const source = readFileSync(file, "utf8");
		const checked = source
			.replace(
				"parseDataKey = (key: string): RecordPath =>",
				"parseDataKey = (key: string) =>",
			)
			.replace(
				"return { collection, rkey }",
				"ensureValidNsid(collection); ensureValidRecordKey(rkey); return { collection, rkey }",
			);
		if (!checked.includes("ensureValidNsid(collection)"))
			throw Error("Unexpected parseDataKey source");
		writeFileSync(
			file,
			`import { ensureValidNsid, ensureValidRecordKey } from '@atproto/syntax'\n${checked}`,
		);
	}
	execFileSync(
		process.execPath,
		[
			tsc,
			"--target",
			"ES2022",
			"--module",
			"NodeNext",
			"--strict",
			"--skipLibCheck",
			"--declaration",
			"--rootDir",
			"src",
			"--outDir",
			"dist",
			"src/index.ts",
		],
		{ cwd, stdio: "inherit" },
	);
}
