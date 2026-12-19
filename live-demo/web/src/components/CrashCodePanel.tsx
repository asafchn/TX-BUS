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
      className="rounded-xl border border-[var(--card-border)] px-3 py-2.5"
      style={{ backgroundColor: 'var(--card-translucent)' }}
    >
      <div className="flex flex-wrap items-center justify-between gap-2 pb-2 border-b border-[var(--border)]">
        <div className="flex items-center gap-2 min-w-0">
          <span
            className="inline-flex items-center justify-center w-5 h-5 rounded-full text-[11px] font-bold"
            style={{
              backgroundColor: armedOnNode.length > 0 ? 'var(--error)' : 'var(--border)',
              color: armedOnNode.length > 0 ? '#ffffff' : 'var(--foreground)',
            }}
          >
            ⚡
          </span>
          <span className="text-[12.5px] font-bold text-[var(--foreground)]">{spec.title}</span>
          <span className="text-[11px] font-mono text-[var(--muted-foreground)]">{spec.fileHint}</span>
          <span className="text-[11px] text-[var(--muted-foreground)] hidden sm:inline">
            — click a highlighted line to arm crash
          </span>
        </div>

        <div className="flex items-center gap-1.5">
          {armedOnNode.length > 0 ? (
            <button
              type="button"
              disabled={disabled}
              onClick={() => onClearNode(nodeId)}
              className="rounded-md px-2 py-0.5 text-[11px] font-mono font-semibold border border-[var(--border)] text-[var(--error)] hover:border-[var(--error)] disabled:opacity-45 transition-colors cursor-pointer"
            >
              Clear ({armedOnNode.length})
            </button>
          ) : null}
          <button
            type="button"
            onClick={onClose}
            aria-label="Close code inspector"
            className="rounded-md px-2 py-0.5 text-[11px] font-mono font-semibold border border-[var(--border)] text-[var(--muted-foreground)] hover:text-[var(--foreground)] transition-colors cursor-pointer"
          >
            ×
          </button>
        </div>
      </div>

      <div className="mt-2 rounded-lg border border-[var(--border)] bg-[var(--background)] overflow-x-auto">
        <div className="min-w-[540px] py-1 font-mono text-[11.5px] leading-[1.65]">
          {spec.lines.map((line, index) => {
            const lineNum = index + 1;
            if (!line.crashPoint) {
              return (
                <div
                  key={lineNum}
                  className="flex items-center gap-2.5 px-2.5 text-[var(--muted-foreground)] select-none"
                >
                  <span className="w-4 text-right text-[10px] opacity-45">{lineNum}</span>
                  <span className="w-4" />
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
                className="w-full flex items-center justify-between gap-3 px-2.5 py-0.5 text-left transition-colors cursor-pointer disabled:opacity-45 disabled:cursor-not-allowed"
                style={{
                  backgroundColor: isArmed ? 'rgba(239, 68, 68, 0.16)' : 'rgba(255, 255, 255, 0.025)',
                  borderLeft: isArmed ? '3px solid var(--error)' : '3px solid transparent',
                }}
              >
                <span className="flex items-center gap-2.5 min-w-0">
                  <span className="w-4 text-right text-[10px] text-[var(--muted-foreground)] opacity-60">
                    {lineNum}
                  </span>
                  <span
                    className="inline-flex items-center justify-center w-4 h-4 rounded-full text-[9.5px] shrink-0"
                    style={{
                      backgroundColor: isArmed ? 'var(--error)' : 'transparent',
                      border: isArmed ? '1px solid var(--error)' : '1px dashed var(--muted-foreground)',
                      color: isArmed ? '#ffffff' : 'var(--muted-foreground)',
                    }}
                  >
                    ⚡
                  </span>
                  <span
                    className="whitespace-pre font-semibold"
                    style={{ color: isArmed ? 'var(--error)' : 'var(--foreground)' }}
                  >
                    {line.code}
                  </span>
                </span>
                {line.effectHint ? (
                  <span
                    className="text-[10px] shrink-0 rounded px-1.5 py-0.5 border"
                    style={{
                      borderColor: isArmed ? 'var(--error)' : 'var(--border)',
                      color: isArmed ? 'var(--error)' : 'var(--muted-foreground)',
                    }}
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
