const textEncoder = new TextEncoder();

export type RankedRelay = {
  address: string;
  index: number;
};

type ScoredRelay = RankedRelay & {
  score: Uint8Array;
};

async function sha256Bytes(value: string): Promise<Uint8Array> {
  const digest = await crypto.subtle.digest(
    "SHA-256",
    textEncoder.encode(value),
  );
  return new Uint8Array(digest);
}

function compareScoresDesc(a: ScoredRelay, b: ScoredRelay): number {
  const len = Math.min(a.score.length, b.score.length);
  for (let i = 0; i < len; i++) {
    if (a.score[i] !== b.score[i]) {
      return b.score[i] - a.score[i];
    }
  }
  if (a.address < b.address) return -1;
  if (a.address > b.address) return 1;
  return 0;
}

/**
 * Ranks configured relays deterministically for a code phrase using Rendezvous
 * Hashing (HRW): SHA-256(code + "|" + address) descending, matching Go's
 * codephrase.RankRelays byte-for-byte.
 */
export async function rankRelayEntries(
  code: string,
  relays: readonly string[],
): Promise<RankedRelay[]> {
  const seen = new Set<string>();
  const unique: RankedRelay[] = [];
  for (let i = 0; i < relays.length; i++) {
    const address = relays[i].trim();
    if (!address || seen.has(address)) continue;
    seen.add(address);
    unique.push({ address, index: i });
  }
  if (unique.length === 0) {
    throw new Error("relay count must be positive");
  }
  const scored: ScoredRelay[] = await Promise.all(
    unique.map(async (entry) => ({
      ...entry,
      score: await sha256Bytes(`${code}|${entry.address}`),
    })),
  );
  scored.sort(compareScoresDesc);
  return scored.map(({ address, index }) => ({ address, index }));
}

export async function rankRelays(
  code: string,
  relays: readonly string[],
): Promise<string[]> {
  const ranked = await rankRelayEntries(code, relays);
  return ranked.map((entry) => entry.address);
}

export async function rankedRelayIndices(
  code: string,
  relays: readonly string[],
): Promise<number[]> {
  const ranked = await rankRelayEntries(code, relays);
  return ranked.map((entry) => entry.index);
}
