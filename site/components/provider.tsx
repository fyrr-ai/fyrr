'use client';
import NextLink from 'next/link';
import { RootProvider } from 'fumadocs-ui/provider/next';
import type { SharedProps } from 'fumadocs-ui/contexts/search';
import { lazy, useState, type ComponentProps, type ReactNode } from 'react';

const SearchDialog = lazy(() => import('./search'));
function Search(props: SharedProps) {
  // A reader who never searches does not download the dialog.
  const [opened, setOpened] = useState(false);
  if (props.open && !opened) setOpened(true);
  return opened && <SearchDialog {...props} />;
}

function SiteLink({ href = '', prefetch: _prefetch, ...props }: ComponentProps<'a'> & { prefetch?: boolean }) {
  // The homepage is deliberately outside Next's router and has no RSC payload.
  if (href === '/' || href.startsWith('http')) return <a href={href} {...props} />;
  return <NextLink href={href} prefetch={false} {...props} />;
}
export function Provider({ children }: { children: ReactNode }) {
  return <RootProvider components={{ Link: SiteLink }} theme={{ enabled: false }}
    search={{ SearchDialog: Search }}>{children}</RootProvider>;
}
