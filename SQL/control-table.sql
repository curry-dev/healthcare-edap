create database healthcare_data_platform;

create table dbo.ingestion_properties
(
    source_folder varchar(100) primary key,
    last_successful_modified_utc datetime2
);

insert into dbo.ingestion_properties
values
('ehr_csv', '1900-01-01'),
('claims', '1900-01-01'),
('ehr_fhir', '1900-01-01'),
('reference', '1900-01-01');

create login adf_user with password = 'MyStrongPwd123';

create user adf_user for login adf_user;

alter role db_datareader add member adf_user;
alter role db_datawriter add member adf_user;
