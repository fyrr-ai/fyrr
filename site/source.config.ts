import { defineConfig } from 'fumadocs-mdx/config';
import { createShikiHighlighter } from 'fumadocs-core/highlight/shiki';
import { rehypeCodeFromHighlighter } from 'fumadocs-core/mdx-plugins/rehype-code.core';
import { createHighlighter } from 'shiki';

const theme = {
  name: 'fyrr',
  type: 'dark' as const,
  colors: { 'editor.background': '#0a0a0a', 'editor.foreground': '#e6e6e6' },
  tokenColors: [
    { scope: ['comment', 'punctuation.definition.comment'], settings: { foreground: '#9a9a9a' } },
    { scope: ['keyword', 'storage', 'entity.name', 'support', 'variable'], settings: { foreground: '#8fa2ff' } },
    { scope: ['string'], settings: { foreground: '#e9d77c' } },
    { scope: ['constant.numeric', 'constant.language'], settings: { foreground: '#ff8f80' } },
  ],
};
export default defineConfig({ mdxOptions: {
  remarkImageOptions: false,
  // The built-in highlighter takes no TextMate theme, so Shiki replaces it.
  rehypeCodeOptions: false,
  rehypePlugins: [() => rehypeCodeFromHighlighter(({ transformers }) => createShikiHighlighter(
    () => createHighlighter({ themes: [theme], langs: [] }),
    { themes: { light: theme, dark: theme }, defaultColor: false, transformers },
  ), { tokens: 'html' })],
} });
