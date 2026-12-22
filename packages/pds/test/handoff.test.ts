import { expect, it } from "vitest";
import { Secp256k1Keypair } from "@atproto/crypto";
import {
	Repo,
	MemoryBlockstore,
	blocksToCarFile,
	verifyCommitSig,
	WriteOpAction,
} from "@atproto/repo";
import { env, runInDurableObject } from "./helpers";
import type { AccountDurableObject } from "../src/account-do";

it("preserves the signed source tree through failed retries, activation and reload", async () => {
	const key = await Secp256k1Keypair.create();
	const source = new MemoryBlockstore();
	const collection = "app.bsky.feed.post";
	const record = {
		$type: collection,
		text: "handoff",
		createdAt: new Date().toISOString(),
	};
	const repo = await Repo.create(source, env.DID, key, [
		{ action: WriteOpAction.Create, collection, rkey: "one", record },
	]);
	const car = await blocksToCarFile(repo.cid, source.blocks);
	const stub = env.ACCOUNT.get(env.ACCOUNT.newUniqueId());
	await runInDurableObject(stub, async (instance: AccountDurableObject) => {
		const facet = await instance.repo();
		await facet.deactivateAccount();
		await facet.importRepo(car);
		await expect(facet.importRepo(car.slice(0, 8))).rejects.toThrow();
		const other = new MemoryBlockstore();
		const wrong = await Repo.create(other, "did:web:other.test", key);
		await expect(
			facet.importRepo(await blocksToCarFile(wrong.cid, other.blocks)),
		).rejects.toThrow(/DID mismatch/);
		const storage = await instance.getStorage();
		const before = await Repo.load(storage);
		expect(before.cid.equals(repo.cid)).toBe(true);
		expect(await verifyCommitSig(before.commit, key.did())).toBe(true);
		await facet.activateAccount();
		const after = await Repo.load(storage);
		expect(after.commit.rev > before.commit.rev).toBe(true);
		expect(after.commit.data.equals(before.commit.data)).toBe(true);
		expect(
			await verifyCommitSig(after.commit, `did:key:${env.SIGNING_KEY_PUBLIC}`),
		).toBe(true);
		expect(await after.getRecord(collection, "one")).toEqual(record);
		await facet.deleteRecord(collection, "one");
		expect(
			await (await Repo.load(storage)).getRecord(collection, "one"),
		).toBeNull();
	});
});
