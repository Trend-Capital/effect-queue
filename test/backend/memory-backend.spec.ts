import { backendConformance } from './backend.conformance.ts';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';

backendConformance('memory', MemoryBackend.layer);
