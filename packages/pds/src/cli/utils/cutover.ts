import { isDeepStrictEqual } from "node:util";
import { verifyRepoCar } from "@atproto/repo";
import { checkRepoComplete } from "./checks.js";
import type { PDSClient } from "./pds-client.js";

// The destination must still have the exact source-signed head. Activation
// produces a new revision with the destination key only after PLC cutover.
export async function assertMigrationReady(
	source: PDSClient,
	target: PDSClient,
	did: string,
	sourceKey: string,
) {
	const status = await target.getAccountStatus();
	if (status.active) throw new Error("Destination must be inactive");
	const check = await checkRepoComplete(target, status);
	if (!check.ok) throw new Error(check.message);
	const { commit, creates } = await verifyRepoCar(
		await target.getRepo(did),
		did,
		sourceKey,
	);
	if (
		commit.cid.toString() !== status.repoCommit ||
		commit.rev !== status.repoRev ||
		creates.length !== status.indexedRecords
	)
		throw new Error("Destination export does not match its repository index");
	if (
		!isDeepStrictEqual(
			await source.getPreferences(),
			await target.getPreferences(),
		)
	)
		throw new Error("Preferences differ. Run pds migrate again.");
	const head = await source.getLatestCommit(did);
	if (head.cid !== status.repoCommit || head.rev !== status.repoRev)
		throw new Error(
			"Source changed. Repeat the transfer before changing identity.",
		);
}
