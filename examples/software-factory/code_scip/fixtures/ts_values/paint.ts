import { dusk as shade, ink } from "./colors";
import * as palette from "./colors";

type Shade = typeof shade;
export function sample() {
  const title = "🎨 shade"; // ink.hue
  const tone: Shade = shade;
  ink.hue = 3;
  ink.hue++;
  const mixed = shade + ink.hue;
  return /* palette */ [
    title, tone, shade, palette.dusk, ink.hue, palette.ink.hue
  ];
}

export function preview(shade: number, ink: typeof palette.ink) {
  return [shade, ink.hue];
}

export function detached() {
  return /*
  */ [shade];
}
