/** Stands for the app's own setup, which a caller imports for its side effects: the lens build drops it. */
(globalThis as { appSetUp?: boolean }).appSetUp = true;
