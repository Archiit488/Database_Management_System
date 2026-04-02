use std::collections::{HashMap, VecDeque}; // 1. Added VecDeque here
use anyhow::{Result, anyhow, Context};
use crate::storage::disk_comms::DiskChannel;

pub struct Frame {
    pub data: Vec<u8>, 
    pub pin_count: u32,
    pub is_dirty: bool,
    pub page_id: Option<usize>,
    pub in_replacer: bool,
}

pub struct BufferPoolManager {
    disk: DiskChannel,
    frames: Vec<Frame>,
    page_table: HashMap<usize, usize>,
    replacer: VecDeque<usize>, // 2. Changed from Vec to VecDeque
    free_list: VecDeque<usize>, // Frames that are empty
    block_size: usize, 
    anon_next: usize,
    anon_start: usize,
    deallocated_list: VecDeque<usize>,
}

impl BufferPoolManager {
    pub fn new(mut disk: DiskChannel, pool_size: usize, anon_start:usize) -> Result<Self> {
        disk.send_command("get block-size")?;
        let block_size: usize = disk.read_line_response()?
            .trim()
            .parse()
            .context("Failed to parse block size from disk")?;

        let mut frames = Vec::with_capacity(pool_size);
        // 3. Use VecDeque's capacity initialization
        let mut replacer = VecDeque::with_capacity(pool_size);
        let mut free_list = VecDeque::with_capacity(pool_size);
        for i in 0..pool_size {
            frames.push(Frame {
                data: vec![0u8; block_size], 
                pin_count: 0,
                is_dirty: false,
                page_id: None,
                in_replacer:false,
            });
            // 4. Initial state: all frames are in the replacer
            free_list.push_back(i);
        }

        Ok(Self {
            disk,
            frames,
            page_table: HashMap::new(),
            replacer,
            free_list,
            block_size,
            anon_next: anon_start,
            anon_start,
            deallocated_list: VecDeque::new(),
        })
    }

    pub fn fetch_page(&mut self, page_id: usize) -> Result<&mut Frame> {
        // HINT: If page_id is in page_table:
        //   - Find frame_idx.
        //   - Remove it from replacer: self.replacer.retain(|&x| x != frame_idx);
        //   - Increment pin_count and return.
        let index_opt = self.page_table.get(&page_id).copied();
        if let Some(index) = index_opt{
            if self.frames[index].in_replacer {self.replacer.retain(|&x| x != index)};
            self.frames[index].pin_count+=1; self.frames[index].in_replacer=false;
            return Ok(&mut self.frames[index]);
        }
        else{
            let vic=self.find_victim()?;
            if let Some(old_id) = self.frames[vic].page_id {
                self.flush_page(old_id)?; // Flush the actual ID
                self.page_table.remove(&old_id); // Crucial: Remove the old mapping!
            }
            self.disk.send_command(&format!("get block {} 1", page_id))?;
            let new_data = self.disk.read_raw_bytes(self.block_size)?;
            self.page_table.insert(page_id, vic);
            let frame=&mut self.frames[vic];
            frame.page_id=Some(page_id);
            frame.data=new_data;
            frame.pin_count=1;
            frame.in_replacer=false;
            frame.is_dirty=false;

            return Ok(&mut self.frames[vic]);
        }
        // HINT: If NOT in table:
        //   - victim_idx = self.find_victim()?; (This should pop_front from VecDeque)
        //   - ... load from disk ...
        
    }

    fn find_victim(&mut self) -> Result<usize> {
        // HINT: Use self.replacer.pop_front() to get the LRU frame index.
        // If it returns None, the pool is full!
        if let Some(free_idx) = self.free_list.pop_front() {
            return Ok(free_idx);
        }   
        let mut victim_index=self.replacer.pop_front().ok_or_else(|| anyhow("Buffer pool is full: All pages are pinned"))?;
        self.frames[victim_index].in_replacer=false;
        return Ok(victim_index);
    }

    pub fn unpin_page(&mut self, page_id: usize, is_dirty: bool) -> Result<()> {
        // HINT: Decrement pin_count. 
        // If pin_count == 0:
        //   - self.replacer.push_back(frame_idx); 
        let index = *self.page_table.get(&page_id)
        .ok_or_else(|| anyhow::anyhow!("Page not found in buffer pool"))?;
        if self.frames[index].is_dirty ==false {self.frames[index].is_dirty=is_dirty;}
        if self.frames[index].pin_count>0 {self.frames[index].pin_count-=1;}
        if(self.frames[index].pin_count == 0){
            if self.frames[index].in_replacer==false {self.replacer.push_back(index);}
            self.frames[index].in_replacer=true;
        }
        return Ok(());
        // (This marks it as the Most Recently Unpinned)
    }

    pub fn flush_page(&mut self, page_id: usize) -> Result<()> {
        let index = *self.page_table.get(&page_id)
           .ok_or_else(|| anyhow::anyhow!("Page not in pool"))?;

        let frame = &mut self.frames[index];

         // CRITICAL: Only flush if it's a scratch page and it's dirty
        if page_id >= self.anon_start && frame.is_dirty {
            let command = format!("put block {} 1", page_id);
            self.disk.send_command(&command)?;
            self.disk.write_raw_bytes(&frame.data)?;
        
            frame.is_dirty = false;
        } 
    // If it's a base table page (page_id < anon_start), we just skip the write
    // because the data hasn't changed anyway!

        Ok(())
    }
    pub fn allocate_page(&mut self) -> Result<&mut Frame> {
        // 1. Get the next available ID from our scratch counter
        let new_page_id = self.deallocated_list.pop_front()
        .unwrap_or_else(|| {
            let id = self.anon_next;
            self.anon_next += 1;
            id
        });

        // 2. Find a victim frame to put this new page into
        let vic = self.find_victim()?;

        // 3. If the victim had an old page, flush it if necessary
        if let Some(old_id) = self.frames[vic].page_id {
            self.flush_page(old_id)?; // Uses your internal anon_start check
            self.page_table.remove(&old_id);
        }

        // 4. Set up the frame as a BLANK page (No Disk Read needed!)
        self.page_table.insert(new_page_id, vic);
        
        let frame = &mut self.frames[vic];
        frame.page_id = Some(new_page_id);
        frame.data.fill(0); // Clear old data from previous page
        frame.pin_count = 1;
        frame.in_replacer = false;
        frame.is_dirty = true; // Mark as dirty because it's new data to be saved later

        Ok(frame)
    }

    pub fn free_page(&mut self, page_id: usize) -> Result<()> {
    // 1. Security Check: Never deallocate base table data
    if page_id < self.anon_start {
        return Err(anyhow!("Cannot free base table page {}", page_id));
    }

    // 2. If the page is currently in the Buffer Pool, "kill" it
    if let Some(&frame_idx) = self.page_table.get(&page_id) {
        let frame = &mut self.frames[frame_idx];
        
        // If it's pinned, someone is still using it!
        if frame.pin_count > 0 {
            return Err(anyhow!("Cannot free page {} while it is pinned", page_id));
        }

        // Reset the frame so it looks empty
        frame.page_id = None;
        frame.is_dirty = false;
        
        // Remove from the mapping
        self.page_table.remove(&page_id);
        
        // Move from the LRU replacer back to the free_list (High Priority)
        self.replacer.retain(|&x| x != frame_idx);
        self.free_list.push_back(frame_idx);
        self.frames[frame_idx].in_replacer = false;
    }

        // 3. Add the ID to our recycled list so allocate_page can reuse it
        self.deallocated_list.push_back(page_id);
    
        Ok(())
    }
}