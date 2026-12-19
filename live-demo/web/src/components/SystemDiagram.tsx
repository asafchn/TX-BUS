'use client';

import { forwardRef, useCallback, useEffect, useImperativeHandle, useMemo, useRef } from 'react';
import { crashNodeForPoint, type CrashNodeId, type CrashPoint, type DemoMode, type NodeFlashStatus } from '@/types/demo';
import { InfraNode } from '@/components/InfraNode';
import {
  TOPOLOGIES,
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
  disabled?: boolean;
  onSelectCrashNode: (nodeId: CrashNodeId) => void;
  onToggleRedis: () => void;
}

const SVG_NS = 'http://www.w3.org/2000/svg';

export const SystemDiagram = forwardRef<SystemDiagramHandle, SystemDiagramProps>(function SystemDiagram(
  {
    mode,
    redisEnabled,
    armedCrashes,
    expandedCrashNode = null,
    flashes,
    offsetCount,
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
      el.setAttribute('stroke', 'var(--muted-foreground)');
      const parts = id.split('-');
      const fromId = parts[1] ?? '';
      const toId = parts[2] ?? '';
      const dashed = isOptOrDashedEdge(fromId, toId);
      el.setAttribute(
        'stroke-opacity',
        toId === 'redis' && !redisEnabledRef.current ? '0.12' : dashed ? '0.34' : '0.48',
      );
    });
    if (packetsLayer) {
      packetsLayer.innerHTML = '';
    }
  }, []);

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
        pathEl.setAttribute('stroke-opacity', '0.95');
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
              const dashed = isOptOrDashedEdge(from, to);
              pathEl.setAttribute('stroke', 'var(--muted-foreground)');
              pathEl.setAttribute(
                'stroke-opacity',
                to === 'redis' && !redisEnabledRef.current ? '0.12' : dashed ? '0.34' : '0.48',
              );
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
    [nodeMap],
  );

  useImperativeHandle(ref, () => ({ emitFlow, clearFlows }), [emitFlow, clearFlows]);

  return (
    <div className="diagram-canvas w-full overflow-x-auto rounded-lg border border-[var(--card-border)]">
      <svg
        viewBox="0 0 1280 520"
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

        <g>
          {edgesWithPaths.map((edge) => (
            <path
              key={edge.id}
              id={edge.id}
              ref={(el) => {
                if (el) {
                  pathRefs.current.set(edge.id, el);
                } else {
                  pathRefs.current.delete(edge.id);
                }
              }}
              d={edge.d}
              fill="none"
              stroke="var(--muted-foreground)"
              strokeOpacity={edge.to === 'redis' && !redisEnabled ? 0.12 : edge.isDashed ? 0.34 : 0.48}
              strokeWidth={1.85}
              strokeDasharray={edge.isDashed ? '5 4' : undefined}
              markerEnd="url(#arrow)"
            />
          ))}
        </g>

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

        <g ref={packetsLayerRef} />
      </svg>
    </div>
  );
});
