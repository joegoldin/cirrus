import { expect, it } from "vitest";
import { Secp256k1Keypair } from "@atproto/crypto";
import {
	Repo,
	MemoryBlockstore,
	blocksToCarFile,
	WriteOpAction,
} from "@atproto/repo";
import { assertMigrationReady } from "../../src/cli/utils/cutover.js";
import { PDSClient } from "../../src/cli/utils/pds-client.js";

it("requires an exact signed export, matching private preferences and an unchanged source head", async () => {
	const did = "did:web:source.test";
	const key = await Secp256k1Keypair.create();
	const store = new MemoryBlockstore();
	const repo = await Repo.create(store, did, key, [
		{
			action: WriteOpAction.Create,
			collection: "app.bsky.actor.profile",
			rkey: "self",
			record: { $type: "app.bsky.actor.profile", displayName: "Test" },
		},
	]);
	const head = { cid: repo.cid.toString(), rev: repo.commit.rev };
	const status = {
		activated: true,
		active: false,
		validDid: true,
		repoCommit: head.cid,
		repoRev: head.rev,
		repoBlocks: store.blocks.size,
		indexedRecords: 1,
		expectedBlobs: 0,
		importedBlobs: 0,
	};
	const source = new PDSClient("https://source.test");
	const target = new PDSClient("https://target.test");
	target.getAccountStatus = async () => status;
	target.getRepo = async () => blocksToCarFile(repo.cid, store.blocks);
	source.getLatestCommit = async () => head;
	source.getPreferences = target.getPreferences = async () => [];
	const check = () => assertMigrationReady(source, target, did, key.did());
	await check();
	const wrong = await Secp256k1Keypair.create();
	await expect(
		assertMigrationReady(source, target, did, wrong.did()),
	).rejects.toThrow(/signature/i);
	head.rev = "changed";
	await expect(check()).rejects.toThrow(/Source changed/);
	source.getPreferences = async () => [{ $type: "example.test.pref" }];
	await expect(check()).rejects.toThrow(/Preferences differ/);
	status.expectedBlobs = 1;
	target.listMissingBlobs = async () => ({
		blobs: [
			{ cid: "missing", recordUri: `at://${did}/app.bsky.actor.profile/self` },
		],
	});
	await expect(check()).rejects.toThrow(/blobs missing/);
});
