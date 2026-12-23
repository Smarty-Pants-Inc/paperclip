// Fork: the codes of input that the server refuses to send. This file imports nothing: the recovery ledger reads the codes while the
// server's modules are still being loaded, and through provider-input-redaction.ts it would reach modules that are not ready yet.

/** Thrown when an identifier, which is never rewritten, holds a registered value: the input is not sent. */
export const PROVIDER_INPUT_ID_HOLDS_VALUE = "provider_input_id_holds_registered_value";
/** The input could not be safely masked, including an unreadable registry or an unsafe identifier. */
export const PROVIDER_INPUT_UNMASKABLE = "provider_input_unmaskable";
/** The error a delivery records when an answer, once masked, is longer than the provider takes: it is not sent. */
export const PROVIDER_INPUT_MASKED_TOO_LONG = "provider_input_masked_too_long";
/** The error a delivery records when a question's combined answers exceed one runner command: nothing is sent. */
export const PROVIDER_INPUT_ANSWER_TOO_LARGE = "provider_input_answer_too_large";
/** The delivery errors after which the person is told, once, that the answer was not sent. */
export const PROVIDER_INPUT_NOT_SENT_CODES: readonly string[] = [PROVIDER_INPUT_UNMASKABLE, PROVIDER_INPUT_MASKED_TOO_LONG, PROVIDER_INPUT_ANSWER_TOO_LARGE];

/** Input that the server refuses to send is no wait: the next try meets the same refusal. Setup records the refusal's own code as the run's error. */
export const REFUSED_INPUT_ERRORS: readonly string[] = [PROVIDER_INPUT_ID_HOLDS_VALUE, ...PROVIDER_INPUT_NOT_SENT_CODES];
