'use client';

import { forwardRef, useCallback, useEffect, useImperativeHandle, useMemo, useRef } from 'react';
import {
  crashNodeForPoint,
  type CrashNodeId,
  type CrashPoint,
  type DemoMode,
  type NodeFlashStatus,
  type TraceStep,
} from '@/types/demo';
import { InfraNode } from '@/components/InfraNode';
import {
  TOPOLOGIES,
  computeEdgeMidpoint,
  computeEdgePath,
  edgeId,
  isOptOrDashedEdge,
  resolveColorValue,
  type TopologyNode,
} from '@/components/topologies';

export interface SystemDiagramHandle {
  emitFlow: (from: string, to: string, label?: string, color?: string, durationMs?: number) => void;
  clearFlows: () => void;
}

export interface SystemDiagramProps {
  mode: DemoMode;
  redisEnabled: boolean;
  armedCrashes: ReadonlySet<CrashPoint>;
  expandedCrashNode?: CrashNodeId | null;
  flashes: Readonly<Record<string, NodeFlashStatus>>;
  offsetCount: number;
  traceSteps?: readonly TraceStep[];
  activeStepIndex?: number | null;
  disabled?: boolean;
  onSelectCrashNode: (nodeId: CrashNodeId) => void;
  onToggleRedis: () => void;
}

const SVG_NS = 'http://www.w3.org/2000/svg';

const STAGE_DIVIDERS: readonly number[] = [323, 699, 942];

const STAGE_COLUMNS: readonly { label: string; centerX: number }[] = [
  { label: '1. INGRESS & SECURITY', centerX: 161.5 },
  { label: '2. ATOMIC OUTBOX', centerX: 511 },
  { label: '3. BROKER ROUTING', centerX: 820.5 },
  { label: '4. CONSUMERS & RECOVERY', centerX: 1111 },
];

export const SystemDiagram = forwardRef<SystemDiagramHandle, SystemDiagramProps>(function SystemDiagram(
  {
    mode,
    redisEnabled,
    armedCrashes,
    expandedCrashNode = null,
    flashes,
    offsetCount,
    traceSteps = [],
    activeStepIndex = null,
    disabled = false,
    onSelectCrashNode,
    onToggleRedis,
  },
  ref,
): JSX.Element {
  const topology = TOPOLOGIES[mode];
  const packetsLayerRef = useRef<SVGGElement | null>(null);
  const pathRefs = useRef<Map<string, SVGPathElement>>(new Map());
  const activeEdgeCounts = useRef<Map<string, number>>(new Map());
  const activeAnimationFrames = useRef<Set<number>>(new Set());
  const redisEnabledRef = useRef<boolean>(redisEnabled);
  redisEnabledRef.current = redisEnabled;

  const activeStep =
    activeStepIndex !== null && activeStepIndex >= 0 && activeStepIndex < traceSteps.length
      ? (traceSteps[activeStepIndex] ?? null)
      : null;
  const hasSpotlight = activeStep !== null;
  const activeEdgeKey = activeStep ? edgeId(activeStep.from, activeStep.to) : null;
  const activeSpotlightColor = activeStep
    ? resolveColorValue(
        activeStep.isCrash ? 'crash' : activeStep.isRemediation ? 'ok' : activeStep.color,
      )
    : null;

  const spotlightRef = useRef<{
    hasSpotlight: boolean;
    activeEdgeKey: string | null;
    activeColor: string | null;
  }>({
    hasSpotlight,
    activeEdgeKey,
    activeColor: activeSpotlightColor,
  });
  spotlightRef.current = {
    hasSpotlight,
    activeEdgeKey,
    activeColor: activeSpotlightColor,
  };

  const nodeMap = useMemo(() => {
    const map = new Map<string, TopologyNode>();
    for (const node of topology.nodes) {
      map.set(node.id, node);
    }
    return map;
  }, [topology.nodes]);

  const edgesWithPaths = useMemo(() => {
    return topology.edges.map(([from, to]) => {
      const a = nodeMap.get(from);
      const b = nodeMap.get(to);
      return {
        id: edgeId(from, to),
        from,
        to,
        d: a && b ? computeEdgePath(a, b) : '',
        isDashed: isOptOrDashedEdge(from, to),
      };
    });
  }, [topology.edges, nodeMap]);

  const edgeIdSet = useMemo(() => new Set(edgesWithPaths.map((e) => e.id)), [edgesWithPaths]);

  const visibleTraceBadges = useMemo(() => {
    if (activeStepIndex === null || activeStepIndex < 0 || traceSteps.length === 0) {
      return [];
    }
    const capped = traceSteps.slice(0, activeStepIndex + 1);
    const byEdge = new Map<
      string,
      {
        step: TraceStep;
        x: number;
        y: number;
        color: string;
        isCurrent: boolean;
      }
    >();

    for (const step of capped) {
      const a = nodeMap.get(step.from);
      const b = nodeMap.get(step.to);
      if (!a || !b) continue;
      const mid = computeEdgeMidpoint(a, b);
      const key = edgeId(step.from, step.to);
      byEdge.set(key, {
        step,
        x: mid.x,
        y: mid.y,
        color: resolveColorValue(step.isCrash ? 'crash' : step.isRemediation ? 'ok' : step.color),
        isCurrent: activeStep !== null && step.index === activeStep.index,
      });
    }

    return Array.from(byEdge.values());
  }, [activeStepIndex, traceSteps, nodeMap, activeStep]);

  const dynamicActiveEdgePath = useMemo(() => {
    if (!activeStep || !activeEdgeKey || edgeIdSet.has(activeEdgeKey)) {
      return null;
    }
    const a = nodeMap.get(activeStep.from);
    const b = nodeMap.get(activeStep.to);
    if (!a || !b) return null;
    const d = computeEdgePath(a, b);
    if (!d) return null;
    return {
      d,
      color: resolveColorValue(
        activeStep.isCrash ? 'crash' : activeStep.isRemediation ? 'ok' : activeStep.color,
      ),
    };
  }, [activeStep, activeEdgeKey, edgeIdSet, nodeMap]);

  const restoreEdgeStyle = useCallback((el: SVGPathElement, id: string, fromId: string, toId: string): void => {
    const spot = spotlightRef.current;
    if (spot.hasSpotlight) {
      if (spot.activeEdgeKey === id && spot.activeColor) {
        el.setAttribute('stroke', spot.activeColor);
        el.setAttribute('stroke-opacity', '1');
        el.setAttribute('stroke-width', '2.6');
      } else {
        el.setAttribute('stroke', 'var(--muted-foreground)');
        el.setAttribute('stroke-opacity', '0.18');
        el.setAttribute('stroke-width', '1.85');
      }
      return;
    }

    const dashed = isOptOrDashedEdge(fromId, toId);
    el.setAttribute('stroke', 'var(--muted-foreground)');
    el.setAttribute('stroke-width', '1.85');
    el.setAttribute(
      'stroke-opacity',
      toId === 'redis' && !redisEnabledRef.current ? '0.12' : dashed ? '0.34' : '0.48',
    );
  }, []);

  const clearFlows = useCallback((): void => {
    const packetsLayer = packetsLayerRef.current;
    const frames = activeAnimationFrames.current;
    const counts = activeEdgeCounts.current;
    const paths = pathRefs.current;
    frames.forEach((rafId) => cancelAnimationFrame(rafId));
    frames.clear();
    counts.clear();
    paths.forEach((el, id) => {
      el.classList.remove('edge-active');
      const parts = id.split('-');
      const fromId = parts[1] ?? '';
      const toId = parts[2] ?? '';
      restoreEdgeStyle(el, id, fromId, toId);
    });
    if (packetsLayer) {
      packetsLayer.innerHTML = '';
    }
  }, [restoreEdgeStyle]);

  useEffect(() => {
    return () => {
      clearFlows();
    };
  }, [mode, clearFlows]);

  const emitFlow = useCallback(
    (from: string, to: string, label?: string, color?: string, durationMs = 820): void => {
      const packetsLayer = packetsLayerRef.current;
      if (!packetsLayer) return;

      const id = edgeId(from, to);
      const existingPath = pathRefs.current.get(id);
      let pathEl = existingPath;
      let isTempPath = false;

      if (!pathEl) {
        const a = nodeMap.get(from);
        const b = nodeMap.get(to);
        if (!a || !b) return;
        const d = computeEdgePath(a, b);
        if (!d) return;
        pathEl = document.createElementNS(SVG_NS, 'path');
        pathEl.setAttribute('d', d);
        pathEl.setAttribute('fill', 'none');
        pathEl.setAttribute('opacity', '0');
        packetsLayer.appendChild(pathEl);
        isTempPath = true;
      }

      if (typeof pathEl.getTotalLength !== 'function' || typeof pathEl.getPointAtLength !== 'function') {
        if (isTempPath) pathEl.remove();
        return;
      }

      const len = pathEl.getTotalLength();
      if (!Number.isFinite(len) || len <= 0) {
        if (isTempPath) pathEl.remove();
        return;
      }

      const resolvedColor = resolveColorValue(color);

      if (!isTempPath) {
        const nextCount = (activeEdgeCounts.current.get(id) ?? 0) + 1;
        activeEdgeCounts.current.set(id, nextCount);
        pathEl.setAttribute('stroke', resolvedColor);
        pathEl.setAttribute('stroke-opacity', '1');
        pathEl.classList.add('edge-active');
      }

      const packetGroup = document.createElementNS(SVG_NS, 'g');
      const dot = document.createElementNS(SVG_NS, 'circle');
      dot.setAttribute('r', '5.5');
      dot.setAttribute('fill', resolvedColor);
      dot.setAttribute('stroke', '#0a0a0b');
      dot.setAttribute('stroke-width', '1.5');
      packetGroup.appendChild(dot);

      if (label) {
        const approxW = Math.max(44, label.length * 6.4 + 14);
        const pill = document.createElementNS(SVG_NS, 'rect');
        pill.setAttribute('x', String(-approxW / 2));
        pill.setAttribute('y', '-26');
        pill.setAttribute('width', String(approxW));
        pill.setAttribute('height', '17');
        pill.setAttribute('rx', '4');
        pill.setAttribute('fill', '#131316');
        pill.setAttribute('stroke', resolvedColor);
        pill.setAttribute('stroke-width', '1');
        packetGroup.appendChild(pill);

        const text = document.createElementNS(SVG_NS, 'text');
        text.setAttribute('y', '-14');
        text.setAttribute('text-anchor', 'middle');
        text.setAttribute('font-size', '10');
        text.setAttribute('font-family', 'ui-monospace, monospace');
        text.setAttribute('font-weight', '600');
        text.setAttribute('fill', '#f4f4f5');
        text.textContent = label;
        packetGroup.appendChild(text);
      }

      packetsLayer.appendChild(packetGroup);

      const start = performance.now();
      let rafId = 0;

      const step = (now: number): void => {
        activeAnimationFrames.current.delete(rafId);
        const t = Math.max(0, Math.min(1, (now - start) / durationMs));
        const pt = pathEl.getPointAtLength(t * len);
        packetGroup.setAttribute('transform', `translate(${pt.x}, ${pt.y})`);

        if (t < 1) {
          rafId = requestAnimationFrame(step);
          activeAnimationFrames.current.add(rafId);
        } else {
          packetGroup.remove();
          if (isTempPath) {
            pathEl.remove();
          } else {
            const remaining = (activeEdgeCounts.current.get(id) ?? 1) - 1;
            if (remaining <= 0) {
              activeEdgeCounts.current.delete(id);
              restoreEdgeStyle(pathEl, id, from, to);
              pathEl.classList.remove('edge-active');
            } else {
              activeEdgeCounts.current.set(id, remaining);
            }
          }
        }
      };

      rafId = requestAnimationFrame(step);
      activeAnimationFrames.current.add(rafId);
    },
    [nodeMap, restoreEdgeStyle],
  );

  useImperativeHandle(ref, () => ({ emitFlow, clearFlows }), [emitFlow, clearFlows]);

  return (
    <div className="diagram-canvas w-full overflow-x-auto rounded-lg border border-[var(--card-border)]">
      <svg
        viewBox="0 -28 1280 548"
        className="w-full min-w-[840px] h-auto block"
        aria-label="TxBus Live System Design Diagram"
      >
        <defs>
          <marker
            id="arrow"
            viewBox="0 0 10 10"
            refX="8"
            refY="5"
            markerWidth="6.5"
            markerHeight="6.5"
            orient="auto-start-reverse"
          >
            <path d="M 0 1 L 10 5 L 0 9 z" fill="var(--muted-foreground)" opacity="0.6" />
          </marker>
        </defs>

        {/* Blueprint Stage Columns Header & Hairline Dividers */}
        <g aria-hidden="true" data-testid="stage-columns">
          <line
            x1={0}
            y1={0}
            x2={1280}
            y2={0}
            stroke="var(--border)"
            strokeOpacity={0.45}
            strokeWidth={1}
          />
          {STAGE_DIVIDERS.map((x) => (
            <line
              key={x}
              x1={x}
              y1={-28}
              x2={x}
              y2={436}
              stroke="var(--border)"
              strokeOpacity={0.45}
              strokeWidth={1}
              strokeDasharray="3 4"
            />
          ))}
          {STAGE_COLUMNS.map((stage) => (
            <text
              key={stage.label}
              x={stage.centerX}
              y={-10}
              textAnchor="middle"
              fontSize={9.5}
              fontFamily="ui-monospace, monospace"
              fontWeight={600}
              letterSpacing="0.08em"
              fill="var(--muted-foreground)"
              opacity={0.65}
            >
              {stage.label}
            </text>
          ))}
        </g>

        {/* Topology Edges */}
        <g>
          {edgesWithPaths.map((edge) => {
            const isSpotlightEdge = hasSpotlight && activeEdgeKey === edge.id;
            const stroke = isSpotlightEdge && activeSpotlightColor ? activeSpotlightColor : 'var(--muted-foreground)';
            const strokeWidth = isSpotlightEdge ? 2.6 : 1.85;
            const strokeOpacity = hasSpotlight
              ? isSpotlightEdge
                ? 1
                : 0.18
              : edge.to === 'redis' && !redisEnabled
                ? 0.12
                : edge.isDashed
                  ? 0.34
                  : 0.48;

            return (
              <path
                key={edge.id}
                id={edge.id}
                data-spotlight={isSpotlightEdge ? 'active' : hasSpotlight ? 'dimmed' : 'idle'}
                ref={(el) => {
                  if (el) {
                    pathRefs.current.set(edge.id, el);
                  } else {
                    pathRefs.current.delete(edge.id);
                  }
                }}
                d={edge.d}
                fill="none"
                stroke={stroke}
                strokeOpacity={strokeOpacity}
                strokeWidth={strokeWidth}
                strokeDasharray={edge.isDashed ? '5 4' : undefined}
                markerEnd="url(#arrow)"
              />
            );
          })}
          {dynamicActiveEdgePath ? (
            <path
              data-testid="dynamic-spotlight-edge"
              d={dynamicActiveEdgePath.d}
              fill="none"
              stroke={dynamicActiveEdgePath.color}
              strokeOpacity={1}
              strokeWidth={2.6}
              strokeDasharray="5 4"
              markerEnd="url(#arrow)"
            />
          ) : null}
        </g>

        {/* Infrastructure Nodes */}
        <g>
          {topology.nodes.map((node) => {
            const crashNode = node.crashPoint;
            let armedCount = 0;
            if (crashNode) {
              for (const point of armedCrashes) {
                if (crashNodeForPoint(point) === crashNode) {
                  armedCount += 1;
                }
              }
            }
            const isArmed = armedCount > 0;
            const isExpanded = Boolean(crashNode && expandedCrashNode === crashNode);
            return (
              <InfraNode
                key={node.id}
                node={node}
                isArmed={isArmed}
                armedCount={armedCount}
                isExpanded={isExpanded}
                redisEnabled={redisEnabled}
                offsetCount={offsetCount}
                flashStatus={flashes[node.id]}
                disabled={disabled}
                onToggleCrash={() => {
                  if (crashNode) onSelectCrashNode(crashNode);
                }}
                onToggleRedis={onToggleRedis}
              />
            );
          })}
        </g>

        {/* Persistent Numbered Hop Badges & Active Label Pill */}
        {visibleTraceBadges.length > 0 ? (
          <g data-testid="trace-overlay" pointerEvents="none">
            {visibleTraceBadges.map(({ step, x, y, color, isCurrent }) => {
              const badgeText = step.isCrash ? `${step.index}!` : String(step.index);
              const label = isCurrent ? step.label : undefined;
              const pillW = label ? Math.max(52, label.length * 6.3 + 16) : 0;
              const pillX = Math.max(8, Math.min(1272 - pillW, x - pillW / 2));
              const pillY = Math.max(-24, y - 30);

              return (
                <g
                  key={step.index}
                  data-testid={`trace-badge-${step.index}`}
                  data-active={isCurrent ? 'true' : 'false'}
                >
                  <circle
                    cx={x}
                    cy={y}
                    r={9.5}
                    fill="#131316"
                    stroke={color}
                    strokeWidth={isCurrent ? 2 : 1.4}
                    opacity={isCurrent ? 1 : 0.85}
                  />
                  <text
                    x={x}
                    y={y + 3.2}
                    textAnchor="middle"
                    fontSize={9.5}
                    fontFamily="ui-monospace, monospace"
                    fontWeight={700}
                    fill={step.isCrash ? '#fca5a5' : '#f4f4f5'}
                  >
                    {badgeText}
                  </text>
                  {label ? (
                    <g data-testid="active-step-pill">
                      <rect
                        x={pillX}
                        y={pillY}
                        width={pillW}
                        height={17}
                        rx={4}
                        fill="#131316"
                        stroke={color}
                        strokeWidth={1.1}
                      />
                      <text
                        x={pillX + pillW / 2}
                        y={pillY + 11.5}
                        textAnchor="middle"
                        fontSize={9.8}
                        fontFamily="ui-monospace, monospace"
                        fontWeight={600}
                        fill="#f4f4f5"
                      >
                        {label}
                      </text>
                    </g>
                  ) : null}
                </g>
              );
            })}
          </g>
        ) : null}

        <g ref={packetsLayerRef} />
      </svg>
    </div>
  );
});
