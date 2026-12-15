// Removes every record the E2E seed created (marker prefix 'HE2E'), including
// earlier runs' deleted records in the recycle bin, so the seed starts clean.
List<SObject> doomed = new List<SObject>();
doomed.addAll([SELECT Id FROM Case WHERE Subject LIKE 'HE2E%']);
doomed.addAll([SELECT Id FROM Opportunity WHERE Name LIKE 'HE2E%']);
doomed.addAll([SELECT Id FROM Contact WHERE LastName LIKE 'HE2E%']);
doomed.addAll([SELECT Id FROM Account WHERE Name LIKE 'HE2E%']);
List<Id> docIds = new List<Id>();
for (ContentVersion cv : [SELECT ContentDocumentId FROM ContentVersion WHERE Title LIKE 'HE2E%' AND IsLatest = true]) {
    docIds.add(cv.ContentDocumentId);
}
doomed.addAll([SELECT Id FROM ContentDocument WHERE Id IN :docIds]);
if (!doomed.isEmpty()) {
    Database.delete(doomed, false);
}

List<SObject> binned = new List<SObject>();
binned.addAll([SELECT Id FROM Case WHERE Subject LIKE 'HE2E%' AND IsDeleted = true ALL ROWS]);
binned.addAll([SELECT Id FROM Opportunity WHERE Name LIKE 'HE2E%' AND IsDeleted = true ALL ROWS]);
binned.addAll([SELECT Id FROM Contact WHERE LastName LIKE 'HE2E%' AND IsDeleted = true ALL ROWS]);
binned.addAll([SELECT Id FROM Account WHERE Name LIKE 'HE2E%' AND IsDeleted = true ALL ROWS]);
if (!binned.isEmpty()) {
    Database.emptyRecycleBin(binned);
}
System.debug('HE2E reset: deleted ' + doomed.size() + ', purged ' + binned.size());
