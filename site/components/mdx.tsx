import defaultComponents from 'fumadocs-ui/mdx';
import type { MDXComponents } from 'mdx/types';
import { origin } from '@/lib/navigation';

export function getMDXComponents(): MDXComponents {
  return {
    ...defaultComponents,
    // Blog posts are static HTML outside Next. Keep GitHub links local in previews.
    a: (props) => props.href?.startsWith(`${origin}/blog/`)
      ? <a {...props} href={props.href.slice(origin.length)} />
      : <defaultComponents.a {...props} />,
    img: (props) => <img {...props} alt={props.alt ?? ''} />,
  };
}
