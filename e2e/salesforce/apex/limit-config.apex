// Restricts the E2E org's backup to the seeded objects, so a run stays fast and
// within the Developer Edition API limits. Run it after Heimdall's first run has
// created the Heimdall_Backup_Config__c records (Heimdall keeps existing statuses).
Set<String> keep = new Set<String>{ 'Account', 'Contact', 'Opportunity', 'Case', 'ContentVersion' };
List<Heimdall_Backup_Config__c> changed = new List<Heimdall_Backup_Config__c>();
for (Heimdall_Backup_Config__c c : [SELECT Id, ObjectName__c, Status__c FROM Heimdall_Backup_Config__c]) {
    String wanted = keep.contains(c.ObjectName__c) ? 'Backup'
                  : (c.Status__c == 'Not Replicable' ? 'Not Replicable' : 'No Backup');
    if (c.Status__c != wanted) {
        c.Status__c = wanted;
        changed.add(c);
    }
}
update changed;
System.debug('HE2E limit-config: changed ' + changed.size());
