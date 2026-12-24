import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { EMBEDDING_DIMENSION, EMBEDDING_MAX_TOKENS, EMBEDDING_MODEL, EMBEDDING_MODEL_REVISION, MODEL_SHA256, TOKENIZER_SHA256 } from "./spec.js";

/** Turns text into unit-length vectors, and counts tokens with the same tokenizer. */
export interface Embedder {
  readonly dimension: number;
  readonly maxTokens: number;
  /** Token count including the model's special tokens ([CLS] and [SEP]). */
  countTokens(text: string): Promise<number>;
  embed(texts: string[]): Promise<Float32Array[]>;
}

export type LocalEmbedderOptions = {
  /** ONNX intra-op threads. The live ingest uses 1, the backfill at most 2. */
  threads?: number;
  /** Where the model files are cached. */
  cacheDir?: string;
  /** If true, never fetch a missing model or tokenizer file from Hugging Face. */
  localFilesOnly?: boolean;
  /** Texts per model call. */
  batchSize?: number;
};

type Tokenizer = {
  encode(text: string): number[];
  (texts: string[], options: Record<string, unknown>): Record<string, unknown>;
};
type Model = (inputs: Record<string, unknown>) => Promise<{ last_hidden_state: { data: Float32Array; dims: number[] } }>;

/**
 * Local bge-small-en-v1.5 (int8 ONNX, CPU). Loaded on first use, so a bm25-only
 * caller never loads the model. CLS pooling and L2 normalization, as the model
 * card specifies for retrieval (https://huggingface.co/BAAI/bge-small-en-v1.5).
 */
export function createLocalEmbedder(options: LocalEmbedderOptions = {}): Embedder {
  let loading: Promise<{ tokenizer: Tokenizer; model: Model }> | null = null;
  // A failed load (for example a model download error) is not cached: the next call retries.
  const load = () => loading ??= (async () => {
    const transformers = await import("@huggingface/transformers");
    if (options.cacheDir) transformers.env.cacheDir = options.cacheDir;
    const localFilesOnly = options.localFilesOnly === true;
    if (localFilesOnly) transformers.env.allowRemoteModels = false;
    const threads = options.threads;
    const [tokenizer, model] = await Promise.all([
      transformers.AutoTokenizer.from_pretrained(EMBEDDING_MODEL, {
        revision: EMBEDDING_MODEL_REVISION,
        local_files_only: localFilesOnly,
      }),
      transformers.AutoModel.from_pretrained(EMBEDDING_MODEL, {
        revision: EMBEDDING_MODEL_REVISION,
        dtype: "q8",
        local_files_only: localFilesOnly,
        ...(threads ? { session_options: { intraOpNumThreads: threads, interOpNumThreads: 1 } } : {}),
      }),
    ]);
    // Passage token counts are made with this exact tokenizer.json, and the vectors in the index come
    // from this exact model file; a different file would disagree silently.
    const sha256 = async (relative: string) => createHash("sha256")
      // A pinned revision is cached under <model>/<revision>/.
      .update(await readFile(path.join(String(transformers.env.cacheDir), EMBEDDING_MODEL, EMBEDDING_MODEL_REVISION, relative))).digest("hex");
    const tokenizerDigest = await sha256("tokenizer.json");
    if (tokenizerDigest !== TOKENIZER_SHA256) throw new Error(`trace_search_tokenizer_mismatch: ${tokenizerDigest}`);
    const modelDigest = await sha256(path.join("onnx", "model_quantized.onnx"));
    if (modelDigest !== MODEL_SHA256) throw new Error(`trace_search_model_mismatch: ${modelDigest}`);
    return { tokenizer: tokenizer as unknown as Tokenizer, model: model as unknown as Model };
  })().catch(error => { loading = null; throw error; });
  // One text per call, as a search query is embedded. A longer call pads every text to its longest, and the int8 model
  // quantizes the whole call, so a passage's vector would depend on its neighbours; it also costs about three times the
  // CPU on the fill's passages (0.178 against 0.061 CPU-seconds each on a c7i).
  const batchSize = options.batchSize ?? 1;
  return {
    dimension: EMBEDDING_DIMENSION,
    maxTokens: EMBEDDING_MAX_TOKENS,
    async countTokens(text) {
      const { tokenizer } = await load();
      return tokenizer.encode(text).length;
    },
    async embed(texts) {
      const { tokenizer, model } = await load();
      const vectors: Float32Array[] = [];
      for (let start = 0; start < texts.length; start += batchSize) {
        const batch = texts.slice(start, start + batchSize);
        // Ingest refuses over-limit passages first, so truncation here only guards a long query.
        const inputs = tokenizer(batch, { padding: true, truncation: true, max_length: EMBEDDING_MAX_TOKENS });
        const { last_hidden_state: hidden } = await model(inputs);
        const [rows, , width] = hidden.dims as [number, number, number];
        const stride = hidden.data.length / rows;
        for (let row = 0; row < rows; row++) {
          // CLS pooling: the first token's hidden state.
          const cls = hidden.data.slice(row * stride, row * stride + width);
          let norm = 0;
          for (const value of cls) norm += value * value;
          norm = Math.sqrt(norm) || 1;
          vectors.push(cls.map(value => value / norm));
        }
      }
      return vectors;
    },
  };
}
