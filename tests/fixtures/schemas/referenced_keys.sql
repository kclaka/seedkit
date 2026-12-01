CREATE TABLE projects (
    slug VARCHAR(100) PRIMARY KEY,
    role_code VARCHAR(100) NOT NULL UNIQUE,
    tenant_code VARCHAR(100) NOT NULL,
    project_code VARCHAR(100) NOT NULL,
    UNIQUE (tenant_code, project_code)
);
CREATE TABLE tasks (
    slug VARCHAR(100) PRIMARY KEY,
    role_code VARCHAR(100) NOT NULL,
    tenant_fk VARCHAR(100) NOT NULL,
    project_fk VARCHAR(100) NOT NULL,
    FOREIGN KEY (role_code) REFERENCES projects(role_code),
    FOREIGN KEY (tenant_fk, project_fk) REFERENCES projects(tenant_code, project_code)
);
