import { backendConformance } from './backend.conformance.ts';
import { REDIS_BACKENDS } from '../support/redis.util.ts';

for (const [client, layer] of Object.entries(REDIS_BACKENDS)) {
  backendConformance(`redis over ${client}`, layer);
}
