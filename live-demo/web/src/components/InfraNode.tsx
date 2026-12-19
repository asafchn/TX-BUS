'use client';

import type { NodeFlashStatus } from '@/types/demo';
import type { NodeTier, TopologyNode } from '@/components/topologies';

export interface ShapeProps {
  node: TopologyNode;
  stroke: string;
  strokeWidth: number;
}

export function TierPill({ x, y, tier }: { x: number; y: number; tier?: NodeTier }): JSX.Element | null {
  if (!tier) return null;
  const isMust = tier === 'MUST';
  const w = isMust ? 40 : 34;

  return (
    <g>
      <rect
        x={x}
        y={y}
        width={w}
        height={15}
        rx={4}
        fill={isMust ? 'var(--primary)' : 'var(--card)'}
        fillOpacity={isMust ? 0.16 : 0.9}
        stroke={isMust ? 'var(--primary)' : 'var(--muted-foreground)'}
        strokeWidth={1}
        strokeDasharray={isMust ? undefined : '3 2'}
      />
      <text
        x={x + w / 2}
        y={y + 10.5}
        textAnchor="middle"
        fill={isMust ? 'var(--primary)' : 'var(--muted-foreground)'}
        fontSize={9.5}
        fontFamily="ui-monospace, monospace"
        fontWeight={700}
      >
        {tier}
      </text>
    </g>
  );
}

export function ClientShape({ node, stroke, strokeWidth }: ShapeProps): JSX.Element {
  const mx = node.x + node.w / 2;
  return (
    <g>
      <rect
        x={node.x}
        y={node.y}
        width={node.w}
        height={node.h - 10}
        rx={9}
        fill="var(--card)"
        stroke={stroke}
        strokeWidth={strokeWidth}
        className="shape-outline"
      />
      <line x1={node.x} y1={node.y + 15} x2={node.x + node.w} y2={node.y + 15} stroke="var(--border)" strokeWidth={1} />
      {[10, 19, 28].map((dx) => (
        <circle key={dx} cx={node.x + dx} cy={node.y + 7.5} r={2.3} fill="var(--muted-foreground)" opacity={0.55} />
      ))}
      <path
        d={`M ${mx - 10} ${node.y + node.h - 10} L ${mx - 14} ${node.y + node.h} L ${mx + 14} ${node.y + node.h} L ${mx + 10} ${node.y + node.h - 10}`}
        fill="var(--border)"
      />
      <text x={mx} y={node.y + 39} textAnchor="middle" fill="var(--foreground)" fontSize={13} fontWeight={700}>
        {node.title}
      </text>
      <text
        x={mx}
        y={node.y + 56}
        textAnchor="middle"
        fill="var(--muted-foreground)"
        fontSize={11}
        fontFamily="ui-monospace, monospace"
      >
        {node.sub}
      </text>
      <TierPill x={node.x + 6} y={node.y - 18} tier={node.tier} />
    </g>
  );
}

export function SecurityShieldShape({
  node,
  stroke,
  strokeWidth,
  isArmed,
  flashStatus,
}: ShapeProps & { isArmed: boolean; flashStatus?: NodeFlashStatus }): JSX.Element {
  const sx = node.x + 20;
  const sy = node.y + node.h / 2;
  const shieldColor =
    flashStatus === 'crash' || isArmed
      ? 'var(--error)'
      : flashStatus === 'warn'
        ? 'var(--warning)'
        : flashStatus === 'ok'
          ? 'var(--success)'
          : (node.accent ?? 'var(--primary)');

  const shieldPath = `M ${sx} ${sy - 11} L ${sx + 9} ${sy - 7} L ${sx + 9} ${sy + 1} C ${sx + 9} ${sy + 7} ${sx + 4} ${sy + 10.5} ${sx} ${sy + 12} C ${sx - 4} ${sy + 10.5} ${sx - 9} ${sy + 7} ${sx - 9} ${sy + 1} L ${sx - 9} ${sy - 7} Z`;
  const checkPath = `M ${sx - 3.5} ${sy + 0.5} L ${sx - 1} ${sy + 3} L ${sx + 4} ${sy - 2.5}`;

  return (
    <g>
      <rect
        x={node.x}
        y={node.y}
        width={node.w}
        height={node.h}
        rx={10}
        fill="var(--card)"
        stroke={stroke}
        strokeWidth={strokeWidth}
        className="shape-outline"
      />
      <path
        d={shieldPath}
        fill={shieldColor}
        fillOpacity={0.14}
        stroke={shieldColor}
        strokeWidth={1.6}
        className="security-shield-icon"
      />
      <path
        d={checkPath}
        fill="none"
        stroke={shieldColor}
        strokeWidth={1.5}
        strokeLinecap="round"
        strokeLinejoin="round"
      />
      <text x={node.x + 36} y={node.y + 25} fill="var(--foreground)" fontSize={12.5} fontWeight={700}>
        {node.title}
      </text>
      <text
        x={node.x + 36}
        y={node.y + 44}
        fill="var(--muted-foreground)"
        fontSize={10.5}
        fontFamily="ui-monospace, monospace"
      >
        {node.sub}
      </text>
      {node.tag ? (
        <text
          x={node.x + 36}
          y={node.y + 60}
          fill={node.accent ?? 'var(--primary)'}
          fontSize={9.5}
          fontFamily="ui-monospace, monospace"
          fontWeight={600}
        >
          {node.tag}
        </text>
      ) : null}
      <TierPill x={node.x + 6} y={node.y - 18} tier={node.tier} />
    </g>
  );
}

export function ServiceShape({
  node,
  stroke,
  strokeWidth,
  isArmed,
  flashStatus,
}: ShapeProps & { isArmed: boolean; flashStatus?: NodeFlashStatus }): JSX.Element {
  const isOpt = node.tier === 'OPT';
  const dotColor =
    flashStatus === 'crash' || isArmed
      ? 'var(--error)'
      : flashStatus === 'warn'
        ? 'var(--warning)'
        : 'var(--success)';

  return (
    <g>
      <rect
        x={node.x}
        y={node.y}
        width={node.w}
        height={node.h}
        rx={10}
        fill="var(--card)"
        stroke={stroke}
        strokeWidth={strokeWidth}
        strokeDasharray={isOpt ? '5 3' : undefined}
        className="shape-outline"
      />
      <rect
        x={node.x + 1}
        y={node.y + 1}
        width={7}
        height={node.h - 2}
        rx={3}
        fill={node.accent ?? 'var(--primary)'}
        opacity={isOpt ? 0.55 : 0.9}
      />
      {flashStatus || isArmed ? (
        <circle cx={node.x + 20} cy={node.y + 22} r={3.5} fill={dotColor} />
      ) : null}
      <text x={node.x + (flashStatus || isArmed ? 30 : 20)} y={node.y + 26} fill="var(--foreground)" fontSize={13} fontWeight={700}>
        {node.title}
      </text>
      <text
        x={node.x + 20}
        y={node.y + 45}
        fill="var(--muted-foreground)"
        fontSize={11}
        fontFamily="ui-monospace, monospace"
      >
        {node.sub}
      </text>
      {node.tag ? (
        <text
          x={node.x + 20}
          y={node.y + 61}
          fill={node.accent ?? 'var(--primary)'}
          fontSize={10}
          fontFamily="ui-monospace, monospace"
          fontWeight={600}
        >
          {node.tag}
        </text>
      ) : null}
      {node.w < 170 ? (
        <TierPill x={node.x + 6} y={node.y - 18} tier={node.tier} />
      ) : (
        <TierPill x={node.x + node.w - (node.tier === 'MUST' ? 46 : 40)} y={node.y + node.h - 21} tier={node.tier} />
      )}
    </g>
  );
}

export function DbCylinderShape({ node, stroke, strokeWidth }: ShapeProps): JSX.Element {
  const rx = node.w / 2;
  const ry = 12;
  const cx = node.x + rx;
  const topY = node.y + ry;
  const botY = node.y + node.h - ry;
  const bodyPath = `M ${node.x} ${topY} L ${node.x} ${botY} A ${rx} ${ry} 0 0 0 ${node.x + node.w} ${botY} L ${node.x + node.w} ${topY}`;

  return (
    <g>
      <path d={bodyPath} fill="var(--card)" stroke={stroke} strokeWidth={strokeWidth} className="shape-outline" />
      <ellipse cx={cx} cy={topY} rx={rx} ry={ry} fill="var(--card)" stroke={stroke} strokeWidth={strokeWidth} className="shape-outline" />
      <path
        d={`M ${node.x} ${topY + 26} A ${rx} ${ry * 0.75} 0 0 0 ${node.x + node.w} ${topY + 26}`}
        fill="none"
        stroke="var(--chart-1)"
        strokeWidth={1.3}
        opacity={0.65}
      />
      <text x={cx} y={topY + 20} textAnchor="middle" fill="var(--foreground)" fontSize={13} fontWeight={700}>
        {node.title}
      </text>
      <text
        x={cx}
        y={topY + 46}
        textAnchor="middle"
        fill="var(--chart-1)"
        fontSize={11}
        fontFamily="ui-monospace, monospace"
        fontWeight={600}
      >
        {node.sub}
      </text>
      {node.tag ? (
        <text
          x={cx}
          y={topY + 61}
          textAnchor="middle"
          fill="var(--muted-foreground)"
          fontSize={9.5}
          fontFamily="ui-monospace, monospace"
        >
          {node.tag}
        </text>
      ) : null}
      <TierPill x={node.x + 6} y={node.y - 18} tier={node.tier} />
    </g>
  );
}

export function RedisHexShape({
  node,
  stroke,
  strokeWidth,
  redisEnabled,
  disabled = false,
  onToggleRedis,
}: ShapeProps & { redisEnabled: boolean; disabled?: boolean; onToggleRedis: () => void }): JSX.Element {
  const cx = node.x + node.w / 2;
  const x0 = node.x;
  const x1 = node.x + node.w;
  const y0 = node.y;
  const y1 = node.y + node.h;
  const cut = 14;
  const stack2 = `M ${x0 + cut} ${y0 + 10} L ${x1 - cut} ${y0 + 10} L ${x1} ${y0 + node.h / 2 + 4} L ${x1 - cut} ${y1} L ${x0 + cut} ${y1} L ${x0} ${y0 + node.h / 2 + 4} Z`;
  const hex = `M ${x0 + cut} ${y0} L ${x1 - cut} ${y0} L ${x1} ${y0 + (node.h - 8) / 2} L ${x1 - cut} ${y1 - 8} L ${x0 + cut} ${y1 - 8} L ${x0} ${y0 + (node.h - 8) / 2} Z`;

  return (
    <g
      className="opt-toggle-node"
      opacity={redisEnabled ? 1 : 0.35}
      onClick={() => {
        if (!disabled) onToggleRedis();
      }}
      role="button"
      tabIndex={disabled ? -1 : 0}
      aria-pressed={redisEnabled}
      aria-disabled={disabled}
      aria-label="Toggle optional Redis cache"
      onKeyDown={(e) => {
        if (disabled) return;
        if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault();
          onToggleRedis();
        }
      }}
    >
      <path d={stack2} fill="var(--card)" stroke="var(--error)" strokeWidth={1.2} opacity={0.45} strokeDasharray="4 2" />
      <path
        d={hex}
        fill="var(--card)"
        stroke={redisEnabled ? stroke : 'var(--muted-foreground)'}
        strokeWidth={strokeWidth}
        strokeDasharray="5 3"
        className="shape-outline"
      />
      <text x={cx} y={y0 + 25} textAnchor="middle" fill="var(--foreground)" fontSize={13} fontWeight={700}>
        {node.title}
      </text>
      <text
        x={cx}
        y={y0 + 42}
        textAnchor="middle"
        fill="var(--error)"
        fontSize={10.5}
        fontFamily="ui-monospace, monospace"
        fontWeight={600}
      >
        {redisEnabled ? node.sub : 'OFF (PG fallback)'}
      </text>
      <TierPill x={cx - 17} y={y0 - 18} tier="OPT" />
    </g>
  );
}

export function KafkaLogShape({
  node,
  stroke,
  strokeWidth,
  offsetCount,
}: ShapeProps & { offsetCount: number }): JSX.Element {
  const laneY0 = node.y + 27;
  const laneH = 11;
  const laneGap = 4;
  const startX = node.x + 30;
  const cellW = Math.floor((node.w - 42) / 5);
  const filledCells = Math.min(5, Math.max(3, 3 + (offsetCount % 3)));

  return (
    <g>
      <rect
        x={node.x}
        y={node.y}
        width={node.w}
        height={node.h}
        rx={6}
        fill="var(--card)"
        stroke={stroke}
        strokeWidth={strokeWidth}
        className="shape-outline"
      />
      <text x={node.x + 12} y={node.y + 19} fill="var(--foreground)" fontSize={13} fontWeight={700}>
        {node.title}
      </text>
      <text
        x={node.x + node.w - 10}
        y={node.y + 19}
        textAnchor="end"
        fill="var(--muted-foreground)"
        fontSize={10.5}
        fontFamily="ui-monospace, monospace"
      >
        {node.sub}
      </text>
      {[0, 1, 2].map((p) => {
        const ly = laneY0 + p * (laneH + laneGap);
        return (
          <g key={p}>
            <text
              x={node.x + 10}
              y={ly + 9}
              fill="var(--muted-foreground)"
              fontSize={9.5}
              fontFamily="ui-monospace, monospace"
            >
              {`P${p}`}
            </text>
            {[0, 1, 2, 3, 4].map((c) => {
              const isFilled = c < filledCells;
              return (
                <rect
                  key={c}
                  x={startX + c * (cellW + 2)}
                  y={ly}
                  width={cellW}
                  height={laneH}
                  rx={2}
                  fill={isFilled ? 'var(--chart-1)' : 'var(--border)'}
                  opacity={isFilled ? 0.35 + c * 0.14 : 0.45}
                />
              );
            })}
          </g>
        );
      })}
      <TierPill x={node.x + 6} y={node.y - 18} tier={node.tier} />
    </g>
  );
}

export function SqsPipeShape({ node, stroke, strokeWidth }: ShapeProps): JSX.Element {
  const y0 = node.y;
  const y1 = node.y + node.h;
  const x0 = node.x;
  const x1 = node.x + node.w;
  const slots = 7;
  const slotW = Math.floor((node.w - 36) / slots);

  return (
    <g>
      <rect x={x0} y={y0} width={node.w} height={node.h} rx={4} fill="var(--card)" stroke="none" />
      <path
        d={`M ${x0 + 8} ${y0} L ${x1 - 8} ${y0} M ${x0 + 8} ${y1} L ${x1 - 8} ${y1} M ${x0} ${y0 + 10} L ${x0} ${y1 - 10} M ${x1} ${y0 + 10} L ${x1} ${y1 - 10}`}
        fill="none"
        stroke={stroke}
        strokeWidth={Math.max(2, strokeWidth)}
        strokeLinecap="round"
        className="shape-outline"
      />
      <text x={x0 + 12} y={y0 + 20} fill="var(--foreground)" fontSize={13} fontWeight={700}>
        {node.title}
      </text>
      <text
        x={x1 - 12}
        y={y0 + 20}
        textAnchor="end"
        fill="var(--warning)"
        fontSize={10.5}
        fontFamily="ui-monospace, monospace"
      >
        {node.sub}
      </text>
      {Array.from({ length: slots }, (_, i) => (
        <rect
          key={i}
          x={x0 + 14 + i * (slotW + 2)}
          y={y0 + 30}
          width={slotW - 2}
          height={node.h - 42}
          rx={3}
          fill={i >= 3 ? 'var(--warning)' : 'var(--border)'}
          opacity={i >= 3 ? 0.55 : 0.35}
        />
      ))}
      <TierPill x={x0 + 6} y={y0 - 18} tier={node.tier} />
    </g>
  );
}

export function SnsHubShape({ node, stroke, strokeWidth }: ShapeProps): JSX.Element {
  const cy = node.y + node.h / 2;
  const bx = node.x + 26;

  return (
    <g>
      <rect
        x={node.x}
        y={node.y}
        width={node.w}
        height={node.h}
        rx={node.h / 2}
        fill="var(--card)"
        stroke={stroke}
        strokeWidth={strokeWidth}
        className="shape-outline"
      />
      <circle cx={bx} cy={cy} r={4} fill="var(--chart-4)" />
      <path
        d={`M ${bx + 6} ${cy - 9} A 11 11 0 0 1 ${bx + 6} ${cy + 9}`}
        fill="none"
        stroke="var(--chart-4)"
        strokeWidth={1.8}
        strokeLinecap="round"
      />
      <path
        d={`M ${bx + 11} ${cy - 14} A 17 17 0 0 1 ${bx + 11} ${cy + 14}`}
        fill="none"
        stroke="var(--chart-4)"
        strokeWidth={1.5}
        opacity={0.65}
        strokeLinecap="round"
      />
      <text x={node.x + 48} y={node.y + 28} fill="var(--foreground)" fontSize={13} fontWeight={700}>
        {node.title}
      </text>
      <text
        x={node.x + 48}
        y={node.y + 45}
        fill="var(--chart-4)"
        fontSize={10.5}
        fontFamily="ui-monospace, monospace"
      >
        {node.sub}
      </text>
      <TierPill x={node.x + 20} y={node.y - 18} tier={node.tier} />
    </g>
  );
}

export function RmqExchangeShape({ node, stroke, strokeWidth }: ShapeProps): JSX.Element {
  const dx = node.x + 22;
  const dy = node.y + node.h / 2;
  const dPath = `M ${dx} ${dy - 20} L ${dx + 20} ${dy} L ${dx} ${dy + 20} L ${dx - 20} ${dy} Z`;
  const barColors = ['var(--error)', 'var(--warning)', 'var(--muted-foreground)'] as const;
  const ratios = [0.9, 0.55, 0.3] as const;

  return (
    <g>
      <rect
        x={node.x + 22}
        y={node.y}
        width={node.w - 22}
        height={node.h}
        rx={8}
        fill="var(--card)"
        stroke={stroke}
        strokeWidth={strokeWidth}
        strokeDasharray={node.tier === 'OPT' ? '5 3' : undefined}
        className="shape-outline"
      />
      <path d={dPath} fill="var(--card)" stroke="var(--chart-2)" strokeWidth={2} />
      <text x={dx} y={dy + 4} textAnchor="middle" fill="var(--chart-2)" fontSize={11} fontWeight={700}>
        EX
      </text>
      <text x={node.x + 48} y={node.y + 22} fill="var(--foreground)" fontSize={13} fontWeight={700}>
        {node.title}
      </text>
      <text
        x={node.x + 48}
        y={node.y + 39}
        fill="var(--chart-2)"
        fontSize={10.5}
        fontFamily="ui-monospace, monospace"
      >
        {node.sub}
      </text>
      {ratios.map((ratio, idx) => (
        <rect
          key={idx}
          x={node.x + 48}
          y={node.y + 46 + idx * 7}
          width={Math.round((node.w - 64) * ratio)}
          height={4.5}
          rx={2}
          fill={barColors[idx]}
          opacity={0.75}
        />
      ))}
      <TierPill x={node.x + 28} y={node.y - 18} tier={node.tier} />
    </g>
  );
}

export function DlqVaultShape({ node, stroke, strokeWidth }: ShapeProps): JSX.Element {
  return (
    <g>
      <rect
        x={node.x}
        y={node.y}
        width={node.w}
        height={node.h}
        rx={8}
        fill="var(--card)"
        stroke={stroke}
        strokeWidth={strokeWidth}
        strokeDasharray="7 4"
        className="shape-outline"
      />
      <rect x={node.x + 12} y={node.y + 13} width={26} height={26} rx={6} fill="var(--warning)" opacity={0.18} />
      <text x={node.x + 25} y={node.y + 31} textAnchor="middle" fill="var(--warning)" fontSize={14} fontWeight={700}>
        ☠
      </text>
      <text x={node.x + 48} y={node.y + 23} fill="var(--foreground)" fontSize={12.5} fontWeight={700}>
        {node.title}
      </text>
      <text
        x={node.x + 48}
        y={node.y + 40}
        fill="var(--warning)"
        fontSize={10.5}
        fontFamily="ui-monospace, monospace"
      >
        {node.sub}
      </text>
      <TierPill x={node.x + node.w - 48} y={node.y + 18} tier="MUST" />
    </g>
  );
}

export function CrashToggleBadge({
  node,
  isArmed,
  armedCount = 0,
  isExpanded = false,
  disabled = false,
  onToggle,
}: {
  node: TopologyNode;
  isArmed: boolean;
  armedCount?: number;
  isExpanded?: boolean;
  disabled?: boolean;
  onToggle: () => void;
}): JSX.Element {
  const cx = node.x + node.w - 15;
  const cy = node.y + 15;
  const badgeLabel = armedCount > 1 ? `⚡${armedCount}` : '⚡';

  return (
    <g
      className="crash-btn"
      opacity={isArmed || isExpanded ? 1 : 0.7}
      onClick={(e) => {
        e.stopPropagation();
        if (!disabled) onToggle();
      }}
      role="button"
      tabIndex={disabled ? -1 : 0}
      aria-pressed={isArmed || isExpanded}
      aria-expanded={isExpanded}
      aria-disabled={disabled}
      aria-label={`Inspect code & toggle crash points on ${node.title}`}
      onKeyDown={(e) => {
        if (disabled) return;
        if (e.key === 'Enter' || e.key === ' ') {
          e.preventDefault();
          e.stopPropagation();
          onToggle();
        }
      }}
    >
      <circle cx={cx} cy={cy} r={16} fill="transparent" />
      {isArmed ? (
        <circle cx={cx} cy={cy} r={13} fill="none" stroke="var(--error)" strokeWidth={1.6} className="armed-ring" />
      ) : null}
      <circle
        cx={cx}
        cy={cy}
        r={armedCount > 1 ? 12 : 10.5}
        fill={isArmed ? 'var(--error)' : isExpanded ? 'var(--primary)' : 'var(--border)'}
      />
      <text
        x={cx}
        y={cy + 3.5}
        textAnchor="middle"
        fontSize={armedCount > 1 ? 9.5 : 11}
        fontWeight={700}
        fill={isArmed || isExpanded ? '#ffffff' : 'var(--foreground)'}
      >
        {badgeLabel}
      </text>
    </g>
  );
}

const FLASH_STROKE_MAP: Record<NodeFlashStatus, string> = {
  ok: 'var(--success)',
  crash: 'var(--error)',
  warn: 'var(--warning)',
  opt: 'var(--chart-2)',
};

export interface InfraNodeProps {
  node: TopologyNode;
  isArmed: boolean;
  armedCount?: number;
  isExpanded?: boolean;
  redisEnabled: boolean;
  offsetCount: number;
  flashStatus?: NodeFlashStatus;
  disabled?: boolean;
  onToggleCrash: (id: string) => void;
  onToggleRedis: () => void;
}

export function InfraNode({
  node,
  isArmed,
  armedCount = 0,
  isExpanded = false,
  redisEnabled,
  offsetCount,
  flashStatus,
  disabled = false,
  onToggleCrash,
  onToggleRedis,
}: InfraNodeProps): JSX.Element {
  const stroke = flashStatus
    ? FLASH_STROKE_MAP[flashStatus]
    : isArmed
      ? 'var(--error)'
      : isExpanded
        ? 'var(--primary)'
        : node.shape === 'dlq'
          ? 'var(--warning)'
          : 'var(--border)';

  const strokeWidth = flashStatus ? 2.8 : isArmed || isExpanded ? 2.2 : node.shape === 'dlq' ? 1.8 : 1.5;

  const renderShape = (): JSX.Element => {
    switch (node.shape) {
      case 'client':
        return <ClientShape node={node} stroke={stroke} strokeWidth={strokeWidth} />;
      case 'shield':
        return (
          <SecurityShieldShape
            node={node}
            stroke={stroke}
            strokeWidth={strokeWidth}
            isArmed={isArmed}
            flashStatus={flashStatus}
          />
        );
      case 'db':
        return <DbCylinderShape node={node} stroke={stroke} strokeWidth={strokeWidth} />;
      case 'redis':
        return (
          <RedisHexShape
            node={node}
            stroke={stroke}
            strokeWidth={strokeWidth}
            redisEnabled={redisEnabled}
            disabled={disabled}
            onToggleRedis={onToggleRedis}
          />
        );
      case 'kafka':
        return <KafkaLogShape node={node} stroke={stroke} strokeWidth={strokeWidth} offsetCount={offsetCount} />;
      case 'sqs':
        return <SqsPipeShape node={node} stroke={stroke} strokeWidth={strokeWidth} />;
      case 'sns':
        return <SnsHubShape node={node} stroke={stroke} strokeWidth={strokeWidth} />;
      case 'rmq':
        return <RmqExchangeShape node={node} stroke={stroke} strokeWidth={strokeWidth} />;
      case 'dlq':
        return <DlqVaultShape node={node} stroke={stroke} strokeWidth={strokeWidth} />;
      case 'service':
      default:
        return (
          <ServiceShape
            node={node}
            stroke={stroke}
            strokeWidth={strokeWidth}
            isArmed={isArmed}
            flashStatus={flashStatus}
          />
        );
    }
  };

  return (
    <g
      id={`node-${node.id}`}
      style={node.crashable && !disabled ? { cursor: 'pointer' } : undefined}
      onClick={
        node.crashable
          ? () => {
              if (!disabled) onToggleCrash(node.id);
            }
          : undefined
      }
    >
      {renderShape()}
      {node.crashable ? (
        <CrashToggleBadge
          node={node}
          isArmed={isArmed}
          armedCount={armedCount}
          isExpanded={isExpanded}
          disabled={disabled}
          onToggle={() => onToggleCrash(node.id)}
        />
      ) : null}
    </g>
  );
}
