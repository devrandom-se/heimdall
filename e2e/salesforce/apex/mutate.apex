// Second phase of the E2E data: changes, a cleared field, deletes and a new file
// version, so the next backup run has new record versions and deleted records.
Account nordic = [SELECT Id FROM Account WHERE Name = 'HE2E Nordic Outdoor AB' LIMIT 1];
nordic.Description = 'Uppdaterad av mutate.apex: ny avtalsperiod 2027.';
nordic.AnnualRevenue = 13750000;
update nordic;

Contact erik = [SELECT Id FROM Contact WHERE LastName = 'HE2E Lund' LIMIT 1];
erik.Email = null;
erik.Title = 'CEO';
update erik;

Opportunity pilot = [SELECT Id FROM Opportunity WHERE Name = 'HE2E Platform pilot' LIMIT 1];
pilot.StageName = 'Negotiation/Review';
pilot.Amount = 82000;
update pilot;

delete [SELECT Id FROM Contact WHERE LastName = 'HE2E Me'];
delete [SELECT Id FROM Case WHERE Subject = 'HE2E Duplicate case'];

ContentVersion note = [SELECT ContentDocumentId FROM ContentVersion WHERE Title = 'HE2E note' AND IsLatest = true LIMIT 1];
insert new ContentVersion(
    ContentDocumentId = note.ContentDocumentId,
    Title = 'HE2E note',
    PathOnClient = 'heimdall-e2e-note.txt',
    VersionData = Blob.valueOf('Heimdall E2E test file\nÅÄÖ åäö — UTF-8 check\nVersion 2\n')
);
System.debug('HE2E mutate: done');
