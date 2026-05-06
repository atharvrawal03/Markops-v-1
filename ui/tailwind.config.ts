import type { Config } from 'tailwindcss';
const config: Config = {
  content: [
    './pages/**/*.{js,ts,jsx,tsx,mdx}',
    './components/**/*.{js,ts,jsx,tsx,mdx}',
    './app/**/*.{js,ts,jsx,tsx,mdx}',
  ],
  theme: {
    extend: {
      animation: {
        'flash-green': 'flashGreen 0.6s ease-out forwards',
        'flash-red':   'flashRed 0.6s ease-out forwards',
      },
      keyframes: {
        flashGreen: {
          '0%':   { boxShadow: '0 0 0 2px rgba(52,211,153,0.8)', backgroundColor: 'rgba(52,211,153,0.08)' },
          '100%': { boxShadow: 'none',                            backgroundColor: 'transparent' },
        },
        flashRed: {
          '0%':   { boxShadow: '0 0 0 2px rgba(251,113,133,0.8)', backgroundColor: 'rgba(251,113,133,0.08)' },
          '100%': { boxShadow: 'none',                             backgroundColor: 'transparent' },
        },
      },
    },
  },
  plugins: [],
};
export default config;
