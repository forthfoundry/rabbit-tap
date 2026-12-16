<!-- Lucide "rabbit" (lucide.dev, ISC licence), animated with motion-v: copied from
     lucide-animated-vue's registry (github.com/omerkoseoglu/lucide-animated-vue, animations ported
     from pqoqubbw/icons, MIT). It plays on hover, or when the header calls startAnimation(). -->
<script setup lang="ts">
import type { Options, Transition } from "motion-v";
import { motion, useAnimationControls } from "motion-v";
import { ref } from "vue";

// motion-v re-exports framer-motion's `Variants`, which its own `variants` prop does not accept
// (vue-tsc fails); the prop's own type is the one to use.
type Variants = NonNullable<Options["variants"]>;

interface Props {
  size?: number;
}

withDefaults(defineProps<Props>(), { size: 28 });

const TRANSITION: Transition = {
  duration: 0.6,
  ease: [0.42, 0, 0.58, 1],
};

const SPEED_VARIANTS: Variants = {
  normal: {
    rotate: 0,
    x: 0,
    y: 0,
  },
  animate: {
    rotate: [0, 5, -5, 3, -3, 0],
    x: [0, 3, -3, 2, -2, 0],
    y: [0, 1.5, -1.5, 1, -1, 0],
    transition: TRANSITION,
  },
};

const controls = useAnimationControls();
const isControlled = ref(false);

function startAnimation() {
  isControlled.value = true;
  controls.start("animate");
}

function stopAnimation() {
  isControlled.value = true;
  controls.start("normal");
}

defineExpose({ startAnimation, stopAnimation });

function handleMouseEnter() {
  if (!isControlled.value) {
    controls.start("animate");
  }
}

function handleMouseLeave() {
  if (!isControlled.value) {
    controls.start("normal");
  }
}
</script>

<template>
  <div @mouseenter="handleMouseEnter" @mouseleave="handleMouseLeave">
    <motion.svg
      :animate="controls"
      fill="none"
      :height="size"
      stroke="currentColor"
      stroke-linecap="round"
      stroke-linejoin="round"
      stroke-width="2"
      :variants="SPEED_VARIANTS"
      viewBox="0 0 24 24"
      :width="size"
      xmlns="http://www.w3.org/2000/svg"
    >
      <path
        d="M18 21h-8a4 4 0 0 1-4-4 7 7 0 0 1 7-7h.2L9.6 6.4a1 1 0 1 1 2.8-2.8L15.8 7h.2c3.3 0 6 2.7 6 6v1a2 2 0 0 1-2 2h-1a3 3 0 0 0-3 3"
      />
      <path d="M13 16a3 3 0 0 1 2.24 5" />
      <path d="M18 12h.01" />
      <path d="M20 8.54V4a2 2 0 1 0-4 0v3" />
      <path d="M7.612 12.524a3 3 0 1 0-1.6 4.3" />
    </motion.svg>
  </div>
</template>
