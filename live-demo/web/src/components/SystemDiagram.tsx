'use client';

import { forwardRef, useCallback, useEffect, useImperativeHandle, useMemo, useRef } from 'react';
import type { CrashPoint, DemoMode, NodeFlashStatus } from '@/types/demo';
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
  emitFlow: (from: string, to: string, label?: string, color?: string) => void;
}

export interface SystemDiagramProps {
  mode: DemoMode;
  redisEnabled: boolean;
  armedCrashes: ReadonlySet<CrashPoint>;
  flashes: Readonly<Record<string, NodeFlashStatus>>;
  offsetCount: number;
  disabled?: boolean;
  onToggleCrash: (point: CrashPoint) => void;
  onToggleRedis: () => void;
}

const SVG_NS = 'http://www.w3.org/2000/svg';

export const SystemDiagram = forwardRef<SystemDiagramHandle, SystemDiagramProps>(function SystemDiagram(
  { mode, redisEnabled, armedCrashes, flashes, offsetCount, disabled = false, onToggleCrash, onToggleRedis },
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

  useEffect(() => {
    const packetsLayer = packetsLayerRef.current;
    const frames = activeAnimationFrames.current;
    const counts = activeEdgeCounts.current;
    const paths = pathRefs.current;
    return () => {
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
    };
  }, [mode]);

  const emitFlow = useCallback(
    (from: string, to: string, label?: string, color?: string): void => {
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
      const durationMs = 460;

      if (!isTempPath) {
        const nextCount = (activeEdgeCounts.current.get(id) ?? 0) + 1;
        activeEdgeCounts.current.set(id, nextCount);
        pathEl.setAttribute('stroke', resolvedColor);
        pathEl.setAttribute('stroke-opacity', '0.95');
        pathEl.classList.add('edge-active');
      }

      const packetGroup = document.createElementNS(SVG_NS, 'g');
      const halo = document.createElementNS(SVG_NS, 'circle');
      halo.setAttribute('r', '10');
      halo.setAttribute('fill', resolvedColor);
      halo.setAttribute('opacity', '0.24');
      packetGroup.appendChild(halo);

      const dot = document.createElementNS(SVG_NS, 'circle');
      dot.setAttribute('r', '6');
      dot.setAttribute('fill', resolvedColor);
      packetGroup.appendChild(dot);

      if (label) {
        const text = document.createElementNS(SVG_NS, 'text');
        text.setAttribute('y', '-11');
        text.setAttribute('text-anchor', 'middle');
        text.setAttribute('font-size', '10.5');
        text.setAttribute('font-family', 'ui-monospace, monospace');
        text.setAttribute('font-weight', '700');
        text.setAttribute('fill', resolvedColor);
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

  useImperativeHandle(ref, () => ({ emitFlow }), [emitFlow]);

  return (
    <div
      className="w-full overflow-x-auto rounded-xl border border-[var(--card-border)]"
      style={{ backgroundColor: 'var(--card-translucent)' }}
    >
      <svg
        viewBox="0 0 1120 470"
        className="w-full min-w-[780px] h-auto block"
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
            const crashPoint = node.crashPoint;
            const isArmed = Boolean(crashPoint && armedCrashes.has(crashPoint));
            return (
              <InfraNode
                key={node.id}
                node={node}
                isArmed={isArmed}
                redisEnabled={redisEnabled}
                offsetCount={offsetCount}
                flashStatus={flashes[node.id]}
                disabled={disabled}
                onToggleCrash={() => {
                  if (crashPoint) onToggleCrash(crashPoint);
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
