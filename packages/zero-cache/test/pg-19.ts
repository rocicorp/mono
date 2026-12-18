import {runPostgresContainer} from './pg-container-setup.ts';

export default runPostgresContainer('postgres:19-alpine', 'UTC+1');
