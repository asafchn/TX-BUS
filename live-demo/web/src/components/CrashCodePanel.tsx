'use client';

import {
  CRASH_CODE_SPECS,
  crashNodeForPoint,
  type CrashNodeId,
  type CrashPoint,
} from '@/types/demo';

export interface CrashCodePanelProps {
  nodeId: CrashNodeId;
  armedCrashes: ReadonlySet<CrashPoint>;
  disabled?: boolean;
  onToggleCrash: (point: CrashPoint) => void;
  onClearNode: (nodeId: CrashNodeId) => void;
  onClose: () => void;
}

export function CrashCodePanel({
  nodeId,
  armedCrashes,
  disabled = false,
  onToggleCrash,
  onClearNode,
  onClose,
}: CrashCodePanelProps): JSX.Element {
  const spec = CRASH_CODE_SPECS[nodeId];
  const armedOnNode = Array.from(armedCrashes).filter((p) => crashNodeForPoint(p) === nodeId);

  return (
    <section
      aria-label={`${spec.title} crash breakpoints`}
      className="rounded-lg border border-[var(--card-border)] bg-[var(--card)] overflow-hidden"
    >
      <div className="flex flex-wrap items-center justify-between gap-2 px-3 py-2 border-b border-[var(--card-border)]">
        <div className="flex items-center gap-2 min-w-0">
          <span className="text-xs font-semibold text-[var(--foreground)]">{spec.title}</span>
          <span className="text-[11px] font-mono text-[var(--muted-foreground)]">{spec.fileHint}</span>
        </div>

        <div className="flex items-center gap-1.5">
          {armedOnNode.length > 0 ? (
            <button
              type="button"
              disabled={disabled}
              onClick={() => onClearNode(nodeId)}
              className="rounded px-2 py-0.5 text-[11px] font-mono border border-[var(--border)] text-[var(--error)] hover:border-[var(--error)] disabled:opacity-45 transition-colors cursor-pointer"
            >
              Clear ({armedOnNode.length})
            </button>
          ) : null}
          <button
            type="button"
            onClick={onClose}
            aria-label="Close code inspector"
            className="rounded px-2 py-0.5 text-[11px] font-mono border border-[var(--border)] text-[var(--muted-foreground)] hover:text-[var(--foreground)] transition-colors cursor-pointer"
          >
            ×
          </button>
        </div>
      </div>

      <div className="bg-[#0c0c0e] overflow-x-auto">
        <div className="min-w-[540px] py-1.5 font-mono text-[11.5px] leading-[1.7]">
          {spec.lines.map((line, index) => {
            const lineNum = index + 1;
            if (!line.crashPoint) {
              return (
                <div
                  key={lineNum}
                  className="flex items-center gap-3 px-3 text-[var(--muted-foreground)] select-none"
                >
                  <span className="w-4 text-right text-[10px] opacity-40">{lineNum}</span>
                  <span className="w-2.5" />
                  <span className="whitespace-pre">{line.code}</span>
                </div>
              );
            }

            const crashPoint = line.crashPoint;
            const isArmed = armedCrashes.has(crashPoint);

            return (
              <button
                key={crashPoint}
                type="button"
                disabled={disabled}
                aria-pressed={isArmed}
                onClick={() => onToggleCrash(crashPoint)}
                className="w-full flex items-center justify-between gap-3 px-3 py-0.5 text-left transition-colors cursor-pointer hover:bg-white/[0.04] disabled:opacity-45 disabled:cursor-not-allowed"
                style={{
                  backgroundColor: isArmed ? 'rgba(239, 68, 68, 0.14)' : undefined,
                  borderLeft: isArmed ? '2px solid var(--error)' : '2px solid transparent',
                }}
              >
                <span className="flex items-center gap-3 min-w-0">
                  <span className="w-4 text-right text-[10px] text-[var(--muted-foreground)] opacity-55">
                    {lineNum}
                  </span>
                  <span
                    className="inline-block w-2.5 h-2.5 rounded-full shrink-0 transition-colors"
                    style={{
                      backgroundColor: isArmed ? 'var(--error)' : 'transparent',
                      border: isArmed ? '1.5px solid var(--error)' : '1.5px solid var(--border)',
                    }}
                  />
                  <span
                    className="whitespace-pre"
                    style={{ color: isArmed ? '#fca5a5' : 'var(--foreground)' }}
                  >
                    {line.code}
                  </span>
                </span>
                {line.effectHint ? (
                  <span
                    className="text-[10.5px] shrink-0"
                    style={{ color: isArmed ? '#fca5a5' : 'var(--muted-foreground)' }}
                  >
                    {line.effectHint}
                  </span>
                ) : null}
              </button>
            );
          })}
        </div>
      </div>
    </section>
  );
}
