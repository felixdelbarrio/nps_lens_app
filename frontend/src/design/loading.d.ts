export type LoadingMode = "replace" | "refresh" | "append";
export function loadingMarkup(mode?: LoadingMode, label?: string): string;
export function beginLoading(root: HTMLElement, mode?: LoadingMode, label?: string): () => void;
export function resetLoading(root: HTMLElement): void;
