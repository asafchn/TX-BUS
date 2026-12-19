import type { Metadata } from 'next';
import type { ReactNode } from 'react';
import './globals.css';

export const metadata: Metadata = {
  title: 'TxBus Live Demo',
  description: 'Transactional outbox, idempotency, and DLQ replay across SQS, Kafka, RabbitMQ, and Hybrid modes.',
};

export default function RootLayout({ children }: Readonly<{ children: ReactNode }>): JSX.Element {
  return (
    <html lang="en">
      <body className="min-h-screen antialiased select-none">
        {children}
      </body>
    </html>
  );
}
